//! The audio publish task: a microphone, or PCM from any other source.
//!
//! The source is read once and fans out to one encoder per rendition. A
//! rendition that fails ends on its own, and the others go on.
//!
//! While the broadcast is muted, a raw source's track declares the end of its
//! audio and publishes nothing, and a pre-encoded source's frames are dropped.

use std::time::Instant;

use moq_ext_sources::{
    AudioFormat, AudioKind, AudioSource, ByPtr, EncodedAudio, Error, PcmFrame, SlotState,
    stats::SharedCell,
};
use n0_future::StreamExt;
use tokio::sync::broadcast;
#[cfg(feature = "capture")]
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use super::{
    Bitrates, Job, SourceClock, encoding::AudioRendition, pump_frames, report_encoded_end,
    status::RenditionState,
};
use crate::{AudioFrameTiming, stats::AudioEncodeStats};

/// Publishes `source` encoded as every rendition of `renditions` until it ends or the slot stops.
pub(super) async fn run(
    mut job: Job,
    source: AudioSource,
    renditions: Vec<AudioRendition>,
    stop: CancellationToken,
) {
    let Some(_tracks) = job.take_over(&stop).await else {
        return;
    };
    let stats = job.stats.audio();
    stats.update(|stats| {
        stats.codec = renditions
            .first()
            .map(|rendition| rendition.encoding.config.codec.to_string());
        stats.renditions = renditions
            .iter()
            .map(|rendition| {
                (
                    rendition.name.clone(),
                    rendition.encoding.config.codec.to_string(),
                )
            })
            .collect();
    });
    let result = match source.kind() {
        #[cfg(feature = "capture")]
        // Opened after `take_over`, because an echo canceller attaches to one
        // microphone at a time, and the publication this one replaces holds
        // it until it stops.
        AudioKind::Microphone(capture) => {
            microphone(&job, &stats, capture.clone(), &renditions, &stop).await
        }
        AudioKind::Pcm { format, fanout } => match fanout.upgrade() {
            Some(fanout) => {
                let frames = fanout.subscribe();
                drop(fanout);
                let _wanted = source.want();
                pcm(&job, &stats, *format, frames, &renditions, &stop).await
            }
            // The producer is already gone.
            None => Ok(()),
        },
        // Another crate in the build turned on microphones in `moq-ext-sources`
        // while this crate's `capture` is off.
        #[cfg(not(feature = "capture"))]
        #[allow(
            unreachable_patterns,
            reason = "a variant exists only with the feature"
        )]
        _ => Err(Error::invalid(
            "publishing a microphone needs the `capture` feature of moq-ext-publisher",
        )),
    };
    if stop.is_cancelled() {
        return;
    }
    match result {
        Ok(()) => {
            debug!("audio source ended");
            job.reporter.slot(SlotState::Ended);
        }
        Err(err) => {
            warn!(error = format_args!("{err:#}"), "audio publish failed");
            job.reporter.slot(SlotState::Failed(ByPtr::new(err)));
        }
    }
}

/// Publishes pre-encoded audio until it ends or the slot stops.
///
/// Each frame goes out in a group of its own, as an encoder's would.
pub(super) async fn run_encoded(mut job: Job, source: EncodedAudio, stop: CancellationToken) {
    let Some(_tracks) = job.take_over(&stop).await else {
        return;
    };
    let stats = job.stats.audio();
    let result = async {
        let EncodedAudio::Aac { config, frames } = source else {
            return Err(Error::invalid(
                "this kind of pre-encoded audio is not supported",
            ));
        };
        let format = moq_mux::import::AudioFormat::Aac;
        let name = format.to_string();
        stats.update(|stats| stats.codec = Some(name.clone()));
        let request = job
            .producer
            .reserve_track(name.as_str())
            .ok_or_else(|| Error::broadcast(moq_net::Error::Duplicate))?;
        let init = moq_mux::import::AudioInit::new(format, config);
        let import = moq_mux::import::Track::audio(request, job.catalog.reserve(), init)
            .map_err(Error::catalog)?;
        info!(track = %name, "publishing pre-encoded audio");
        // Muted, the frames are dropped: nothing here can encode silence in AAC.
        let muted = job.audio_muted.clone();
        let frames = frames.filter(move |_| !*muted.borrow()).boxed();
        pump_frames(&job, &name, frames, import, &stop, |track, _| {
            stats.update(|stats| stats.frames += 1);
            track.cut(None).map_err(Error::decoder)
        })
        .await
    }
    .await;
    if !stop.is_cancelled() {
        report_encoded_end(&job.reporter, result, "audio");
    }
}

/// Encodes PCM from a fan-out receiver into every rendition.
async fn pcm(
    job: &Job,
    stats: &SharedCell<AudioEncodeStats>,
    format: AudioFormat,
    mut frames: broadcast::Receiver<PcmFrame>,
    renditions: &[AudioRendition],
    stop: &CancellationToken,
) -> Result<(), Error> {
    let input = moq_audio::encode::Input::new(format.sample_rate, format.layout);
    let mut encoders = Encoders::start(job, stats, input, renditions)?;
    info!(renditions = ?encoders.names(), rate = format.sample_rate, "publishing audio");
    let mut bitrates = job.bitrates.clone();
    // Rates asked for before the encoders existed apply now.
    encoders.retune(&bitrates.borrow_and_update().clone());

    let mut source_clock = SourceClock::new(job.clock.clone());
    let mut mute = job.audio_muted.clone();
    let mut muted = *mute.borrow_and_update();
    // The first frame of a publication follows nothing it published. The
    // lost frames count towards the next frame, timed or not.
    let mut discontinuity = true;
    let mut dropped = 0;
    loop {
        let frame = tokio::select! {
            biased;
            () = stop.cancelled() => break,
            Ok(()) = mute.changed() => {
                let now = *mute.borrow_and_update();
                if now && !muted {
                    // The end goes out now, so players fill the pause instead of waiting.
                    encoders.discontinuity()?;
                }
                // The first frame after an unmute anchors the timeline again.
                discontinuity |= muted && !now;
                muted = now;
                continue;
            }
            // The sender goes with the slot. Once it has, nothing more can be asked.
            Ok(()) = bitrates.changed() => {
                encoders.retune(&bitrates.borrow_and_update().clone());
                continue;
            }
            frame = frames.recv() => frame,
        };
        let PcmFrame {
            mut frame,
            sent_at,
            gap,
        } = match frame {
            Ok(frame) => frame,
            Err(broadcast::error::RecvError::Lagged(missed)) => {
                debug!(missed, "the audio publish fell behind its source");
                stats.update(|stats| stats.dropped += missed);
                dropped += missed;
                continue;
            }
            Err(broadcast::error::RecvError::Closed) => break,
        };
        if muted {
            continue;
        }
        if gap {
            // The source lost audio. The timeline starts again at this frame,
            // so the lost time stays in the timestamps.
            encoders.reanchor();
            discontinuity = true;
        }
        let source_timestamp = frame.timestamp;
        frame.timestamp = source_clock.map(source_timestamp, None);
        // Taken for every frame, so a timing reports what happened since the
        // frame before it, timed or not.
        let starts_over = std::mem::take(&mut discontinuity) | source_clock.broke();
        let lost = std::mem::take(&mut dropped);
        encoders.write(frame, || FrameNote {
            source_timestamp,
            captured_at: Some(sent_at),
            format,
            discontinuity: starts_over,
            dropped: lost,
        })?;
    }
    encoders.finish()
}

/// The encoder of every rendition that still runs, fed from one source.
struct Encoders<'a> {
    job: &'a Job,
    stats: &'a SharedCell<AudioEncodeStats>,
    /// Each running rendition's track name and encoder, in the order given.
    live: Vec<(String, moq_audio::encode::Producer)>,
    /// Why the last rendition to fail failed, for when none is left.
    last_err: Option<Error>,
}

impl<'a> Encoders<'a> {
    /// Opens an encoder per rendition for samples in `input`, and reports the slot running.
    ///
    /// A rendition whose encoder does not open fails alone. Fails only when
    /// none opens.
    fn start(
        job: &'a Job,
        stats: &'a SharedCell<AudioEncodeStats>,
        input: moq_audio::encode::Input,
        renditions: &[AudioRendition],
    ) -> Result<Self, Error> {
        let mut encoders = Self {
            job,
            stats,
            live: Vec::with_capacity(renditions.len()),
            last_err: None,
        };
        for rendition in renditions {
            let options = rendition.encoding.options(rendition.name.clone());
            match moq_audio::encode::Producer::new(
                &job.producer,
                job.catalog.clone(),
                input.clone(),
                &options,
            ) {
                Ok(encoder) => {
                    job.reporter.rendition(
                        &rendition.name,
                        RenditionState::Encoding {
                            encoder: rendition.encoding.config.codec.to_string(),
                        },
                    );
                    encoders.live.push((rendition.name.clone(), encoder));
                }
                Err(err) => encoders.fail(&rendition.name, Error::encoder(err)),
            }
        }
        encoders.check_any()?;
        job.reporter.slot(SlotState::Running);
        Ok(encoders)
    }

    /// Returns the track names of the running renditions.
    fn names(&self) -> Vec<&str> {
        self.live.iter().map(|(name, _)| name.as_str()).collect()
    }

    /// Marks rendition `name` failed with `err`, and drops it from the stats.
    fn fail(&mut self, name: &str, err: Error) {
        fail_rendition(self.job, self.stats, name, &err);
        self.last_err = Some(err);
    }

    /// Fails with the last rendition's error once none is left.
    fn check_any(&mut self) -> Result<(), Error> {
        if self.live.is_empty() {
            Err(self
                .last_err
                .take()
                .unwrap_or_else(|| Error::invalid("no audio renditions")))
        } else {
            Ok(())
        }
    }

    /// Retunes every running rendition that `rates` names to its rate.
    fn retune(&mut self, rates: &Bitrates) {
        for (name, encoder) in &mut self.live {
            let Some(&rate) = rates.get(name.as_str()) else {
                continue;
            };
            if encoder.bitrate() == rate {
                continue;
            }
            match encoder.set_bitrate(rate) {
                Ok(()) => debug!(rendition = %name, bps = rate.as_bps(), "audio bitrate retuned"),
                Err(err) => {
                    warn!(rendition = %name, bps = rate.as_bps(), error = %err, "audio bitrate refused");
                }
            }
        }
    }

    /// Starts every encoder's timeline again at the next frame.
    fn reanchor(&mut self) {
        for (_, encoder) in &mut self.live {
            encoder.reanchor();
        }
    }

    /// Declares the end of every rendition's audio now, as a mute does.
    ///
    /// A rendition whose encoder fails ends, and this fails only when none is left.
    fn discontinuity(&mut self) -> Result<(), Error> {
        self.retain_working(|encoder| encoder.discontinuity().map(drop))
    }

    /// Runs `step` on every rendition's encoder, ending each one it fails on.
    ///
    /// Fails only when no rendition is left.
    fn retain_working(
        &mut self,
        mut step: impl FnMut(&mut moq_audio::encode::Producer) -> Result<(), moq_audio::Error>,
    ) -> Result<(), Error> {
        let mut failed = Vec::new();
        self.live.retain_mut(|(name, encoder)| match step(encoder) {
            Ok(()) => true,
            Err(err) => {
                failed.push((std::mem::take(name), Error::encoder(err)));
                false
            }
        });
        for (name, err) in failed {
            self.fail(&name, err);
        }
        self.check_any()
    }

    /// Encodes `frame` into every rendition.
    ///
    /// A rendition whose encoder fails ends, and this fails only when none is
    /// left. Sends the frame's timing while an
    /// [`AudioTimings`](crate::AudioTimings) exists, and calls `note` only
    /// then.
    fn write(
        &mut self,
        frame: moq_audio::Frame,
        note: impl FnOnce() -> FrameNote,
    ) -> Result<(), Error> {
        let job = self.job;
        let timed = job
            .audio_timings
            .is_observed()
            .then(|| (note(), self.sent(), Instant::now()));
        self.retain_working(|encoder| encoder.write(&frame))?;
        self.stats.update(|stats| stats.frames += 1);
        if let Some((note, (packets_before, bytes_before), written_at)) = timed {
            let encoded_at = Instant::now();
            let (packets, bytes) = self.sent();
            let channels = note.format.layout.channels() as usize;
            job.audio_timings.send(AudioFrameTiming {
                source_timestamp: note.source_timestamp,
                timestamp: frame.timestamp,
                samples: frame.data.len() / (size_of::<f32>() * channels).max(1),
                format: note.format,
                captured_at: note.captured_at,
                written_at,
                encoded_at,
                packets: packets.saturating_sub(packets_before),
                encoded_bytes: bytes.saturating_sub(bytes_before),
                discontinuity: note.discontinuity,
                dropped: note.dropped,
            });
        }
        Ok(())
    }

    /// Returns the packets and payload bytes the catalog counted so far, summed over the running renditions.
    // TODO(upstream): `stats()` builds a map of every rendition for the
    // entries read here. A per-track accessor, or counts from
    // `encode::Producer::write`, would avoid that.
    fn sent(&self) -> (u64, u64) {
        let stats = self.job.catalog.stats();
        self.live
            .iter()
            .fold((0, 0), |(packets, bytes), (name, _)| {
                let sent = stats.get(name.as_str());
                // The catalog keys its stats by rendition ID, which is the track name for audio.
                debug_assert!(sent.is_some(), "no catalog stats for audio track {name}");
                sent.map_or((packets, bytes), |sent| {
                    (packets + sent.frames, bytes + sent.bytes)
                })
            })
    }

    /// Finishes every rendition's track once every packet is out.
    fn finish(self) -> Result<(), Error> {
        let mut result = Ok(());
        for (name, encoder) in self.live {
            if let Err(err) = encoder.finish() {
                debug!(rendition = %name, error = %err, "audio rendition did not finish cleanly");
                result = Err(Error::encoder(err));
            }
        }
        result
    }
}

/// Reports rendition `name` failed with `err`, and drops it from the stats.
fn fail_rendition(job: &Job, stats: &SharedCell<AudioEncodeStats>, name: &str, err: &Error) {
    warn!(rendition = %name, error = format_args!("{err:#}"), "audio rendition failed");
    stats.update(|stats| drop(stats.renditions.remove(name)));
    job.reporter.rendition(
        name,
        RenditionState::Failed(ByPtr::new(Error::encoder_msg(format!("{err:#}")))),
    );
}

/// The fields of an [`AudioFrameTiming`] known before the frame is encoded.
struct FrameNote {
    source_timestamp: moq_net::Timestamp,
    captured_at: Option<Instant>,
    format: AudioFormat,
    discontinuity: bool,
    dropped: u64,
}

/// Captures a microphone and publishes it with moq-audio's capture publication.
///
/// The capture producer owns the device. Its future is not `Send` on macOS,
/// so it runs on a thread of its own, and this task drives one consumer of it.
#[cfg(feature = "capture")]
async fn microphone(
    job: &Job,
    stats: &SharedCell<AudioEncodeStats>,
    capture: moq_audio::capture::Config,
    renditions: &[AudioRendition],
    stop: &CancellationToken,
) -> Result<(), Error> {
    let (consumer_tx, consumer) = oneshot::channel();
    let driver_stop = stop.child_token();
    let driver = moq_ext_sources::local_task::spawn(
        "audio-capture",
        driver_stop.clone(),
        move |stop| async move {
            let capture = match moq_audio::capture::Producer::open(capture).await {
                Ok(capture) => capture,
                Err(err) => {
                    let _ = consumer_tx.send(Err(Error::device(err)));
                    return;
                }
            };
            if consumer_tx.send(Ok(capture.consume())).is_err() {
                return;
            }
            // A failure also reaches the consumer, which reports it.
            tokio::select! {
                result = capture.run() => {
                    if let Err(err) = result {
                        debug!(error = %err, "microphone capture stopped");
                    }
                }
                () = stop.cancelled() => {}
            }
        },
    )?;
    let result = async {
        let consumer = consumer
            .await
            .map_err(|_| Error::device_msg("the microphone thread stopped before it started"))??;
        capture_loop(job, stats, consumer, renditions, stop).await
    }
    .await;
    // The capture thread holds the device and the echo canceller. A
    // publication replacing this one asks for them as soon as this returns,
    // so the thread must let go first.
    driver_stop.cancel();
    driver.joined().await;
    result
}

/// Encodes the buffers of a microphone's capture into every rendition until it fails or the slot stops, following the broadcast's mute.
///
/// Encoded here rather than by moq-audio's capture publication, so the
/// renditions share one read of the capture and each encoder stays reachable
/// from this task.
#[cfg(feature = "capture")]
async fn capture_loop(
    job: &Job,
    stats: &SharedCell<AudioEncodeStats>,
    mut capture: moq_audio::capture::Consumer,
    renditions: &[AudioRendition],
    stop: &CancellationToken,
) -> Result<(), Error> {
    let input = capture.input().clone();
    let rate = input.sample_rate;
    let format = AudioFormat {
        sample_rate: rate,
        layout: input.layout,
    };
    let mut encoders = Encoders::start(job, stats, input, renditions)?;
    info!(renditions = ?encoders.names(), rate, "publishing microphone");
    let mut mute = job.audio_muted.clone();
    let mut muted = *mute.borrow_and_update();
    let mut bitrates = job.bitrates.clone();
    // Rates asked for before the encoders existed apply now.
    encoders.retune(&bitrates.borrow_and_update().clone());
    // The first buffer of a publication follows nothing it published.
    let mut discontinuity = true;
    loop {
        let buffer = tokio::select! {
            biased;
            () = stop.cancelled() => break,
            Ok(()) = mute.changed() => {
                let now = *mute.borrow_and_update();
                if now && !muted {
                    // The end goes out now, so players fill the pause instead of waiting.
                    encoders.discontinuity()?;
                }
                // The first buffer after an unmute anchors the timeline again.
                discontinuity |= muted && !now;
                muted = now;
                continue;
            }
            // The sender goes with the slot. Once it has, nothing more can be asked.
            Ok(()) = bitrates.changed() => {
                encoders.retune(&bitrates.borrow_and_update().clone());
                continue;
            }
            buffer = capture.read() => buffer,
        };
        // moq-audio does not reopen a failed capture, so the publication
        // ends here and the caller reports the failure.
        let buffer = buffer.map_err(capture_error)?;
        // Read while muted, so the capture keeps up, and published not at all.
        if muted {
            continue;
        }
        if buffer.gap {
            // Samples went missing, so the sample count no longer follows the clock.
            encoders.reanchor();
            discontinuity = true;
            stats.update(|stats| stats.dropped += 1);
        }
        if buffer.data.is_empty() {
            continue;
        }
        let mut data = Vec::with_capacity(size_of_val(&*buffer.data));
        for sample in buffer.data.iter() {
            data.extend_from_slice(&sample.to_le_bytes());
        }
        let timestamp = captured_at(&job.clock, buffer.captured);
        let frame = moq_audio::Frame::new(timestamp, data.into());
        let starts_over = std::mem::take(&mut discontinuity);
        encoders.write(frame, || FrameNote {
            source_timestamp: timestamp,
            // A capture instant is at most a device buffer before now, so std's clock holds it.
            captured_at: Some(buffer.captured.into_std()),
            format,
            discontinuity: starts_over,
            dropped: 0,
        })?;
    }
    encoders.finish()
}

/// Returns `captured` on the broadcast clock, or the clock's now for an instant it cannot name.
///
/// A host can stamp a buffer a little after now, and a clock created after
/// the capture started cannot name an instant before it.
#[cfg(feature = "capture")]
fn captured_at(clock: &moq_mux::Clock, captured: moq_net::clock::Instant) -> moq_net::Timestamp {
    clock.capture(captured).unwrap_or_else(|_| clock.now())
}

/// Returns a capture's failure as a device or an encoder error.
#[cfg(feature = "capture")]
fn capture_error(err: moq_audio::Error) -> Error {
    match err {
        moq_audio::Error::Device(_) | moq_audio::Error::Capture(_) | moq_audio::Error::Busy(_) => {
            Error::device(err)
        }
        err => Error::encoder(err),
    }
}
