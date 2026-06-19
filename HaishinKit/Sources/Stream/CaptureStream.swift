import AVFAudio
import AVFoundation
import CoreMedia

/// A capture-only stream that runs HaishinKit's encode pipeline (HEVC video / AAC
/// audio, via the `package` ``OutgoingStream``) driven by a ``MediaMixer`` and exposes
/// the **encoded** frames as public `AsyncStream`s — with **no network publish and no
/// container muxer**.
///
/// Added by Digital Fabric Corp's BraidVault fork (`braidvault-2.2.5`) so a secure
/// on-device capture engine can tap the encoded output that HaishinKit 2.2.5 otherwise
/// keeps `internal`/`package` (`VideoCodec`/`AudioCodec.outputStream`,
/// `OutgoingStream.{video,audio}OutputStream`). See `HAISHINKIT-INTEGRATION.md`.
///
/// Usage:
/// ```swift
/// let stream = CaptureStream()
/// var v = await stream.videoSettings; v.profileLevel = ...; try await stream.setVideoSettings(v)
/// await mixer.addOutput(stream)            // start feeding raw frames
/// await mixer.startRunning()               // encoding auto-starts on first frame
/// for await sample in await stream.encodedVideoStream { /* sealed-chunk pipeline */ }
/// ```
public actor CaptureStream {
    /// The selected video track id (``MediaMixerOutput``).
    public private(set) var videoTrackId: UInt8? = UInt8.max
    /// The selected audio track id (``MediaMixerOutput``).
    public private(set) var audioTrackId: UInt8? = UInt8.max

    /// Encoded HEVC access units, as they leave the video encoder.
    public let encodedVideoStream: AsyncStream<CMSampleBuffer>
    /// Encoded AAC buffers (`AVAudioCompressedBuffer`) with their presentation time.
    public let encodedAudioStream: AsyncStream<(AVAudioBuffer, AVAudioTime)>

    private let outgoing = OutgoingStream()
    private var started = false
    private var tasks: [Task<Void, Never>] = []
    private var videoContinuation: AsyncStream<CMSampleBuffer>.Continuation?
    private var audioContinuation: AsyncStream<(AVAudioBuffer, AVAudioTime)>.Continuation?

    public init() {
        var videoContinuation: AsyncStream<CMSampleBuffer>.Continuation!
        encodedVideoStream = AsyncStream { videoContinuation = $0 }
        var audioContinuation: AsyncStream<(AVAudioBuffer, AVAudioTime)>.Continuation!
        encodedAudioStream = AsyncStream { audioContinuation = $0 }
        self.videoContinuation = videoContinuation
        self.audioContinuation = audioContinuation
    }

    /// The video compression properties (HEVC). Configure before the mixer runs.
    public var videoSettings: VideoCodecSettings {
        outgoing.videoSettings
    }

    /// The audio compression properties (AAC).
    public var audioSettings: AudioCodecSettings {
        outgoing.audioSettings
    }

    /// Sets the video compression properties.
    public func setVideoSettings(_ settings: VideoCodecSettings) throws {
        outgoing.videoSettings = settings
    }

    /// Sets the audio compression properties.
    public func setAudioSettings(_ settings: AudioCodecSettings) throws {
        outgoing.audioSettings = settings
    }

    /// Stops the encode pipeline and finishes the encoded streams.
    public func stopRunning() {
        guard started else {
            return
        }
        started = false
        for task in tasks {
            task.cancel()
        }
        tasks.removeAll()
        outgoing.stopRunning()
        videoContinuation?.finish()
        audioContinuation?.finish()
    }

    // The encode pipeline auto-starts on the first frame from the mixer (no `publish()`
    // is required for capture-only use). Mirrors `OutgoingStream` wiring in RTMPStream.
    private func startIfNeeded() {
        guard !started else {
            return
        }
        started = true
        outgoing.startRunning()
        // Buffered raw-video input → video encoder (honours `videoInputBufferCounts`).
        tasks.append(Task {
            for await sampleBuffer in outgoing.videoInputStream {
                outgoing.append(video: sampleBuffer)
            }
        })
        // Encoded HEVC out.
        tasks.append(Task {
            for await sampleBuffer in outgoing.videoOutputStream {
                videoContinuation?.yield(sampleBuffer)
            }
        })
        // Encoded AAC out.
        tasks.append(Task {
            for await output in outgoing.audioOutputStream {
                audioContinuation?.yield(output)
            }
        })
    }

    private func append(_ sampleBuffer: CMSampleBuffer) {
        startIfNeeded()
        outgoing.append(sampleBuffer)
    }

    private func append(_ audioBuffer: AVAudioBuffer, when: AVAudioTime) {
        startIfNeeded()
        outgoing.append(audioBuffer, when: when)
    }
}

extension CaptureStream: MediaMixerOutput {
    public func selectTrack(_ id: UInt8?, mediaType: CMFormatDescription.MediaType) {
        switch mediaType {
        case .audio:
            audioTrackId = id
        case .video:
            videoTrackId = id
        default:
            break
        }
    }

    nonisolated public func mixer(_ mixer: MediaMixer, didOutput sampleBuffer: CMSampleBuffer) {
        Task { await append(sampleBuffer) }
    }

    nonisolated public func mixer(_ mixer: MediaMixer, didOutput buffer: AVAudioPCMBuffer, when: AVAudioTime) {
        Task { await append(buffer, when: when) }
    }
}
