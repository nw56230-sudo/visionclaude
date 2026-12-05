import Foundation
import Combine
import UIKit
import MWDATCore
import MWDATCamera

/// Streams frames from Meta glasses using the Wearables Device Access Toolkit 1.x.
///
/// 1.x flow (matches Meta's CameraAccess sample):
///   1. App is registered with Meta AI (`registrationState == .registered`).
///   2. `Wearables.shared.createSession(deviceSelector:)` -> `DeviceSession`, then `session.start()`.
///   3. When the session reaches `.started`: check/request camera permission,
///      `session.addCamera(config:)` -> `Camera`, then `camera.stream.start()`.
@MainActor
class RayBanManager: NSObject, ObservableObject, FrameSource {

    // MARK: - FrameSource Protocol

    @Published var latestFrame: Data?
    @Published var latestImage: UIImage?
    @Published private(set) var isRunning: Bool = false
    @Published private(set) var connectionStatus: FrameSourceStatus = .disconnected
    @Published var frameCount: Int = 0

    let sourceType: FrameSourceType = .rayBan

    // MARK: - State

    @Published var glassesName: String = "Not Connected"
    @Published var hasActiveDevice: Bool = false
    @Published var registrationState: String = "unregistered"
    @Published var isRegistered: Bool = false

    // DAT SDK
    private var deviceSelector: AutoDeviceSelector?
    private var deviceSession: DeviceSession?
    private var camera: MWDATCamera.Camera?
    private var sessionTokens = ListenerTokenBag()
    private var streamTokens = ListenerTokenBag()
    private var deviceMonitorTask: Task<Void, Never>?
    private var registrationTask: Task<Void, Never>?

    private var frameInterval: TimeInterval = 1.0
    private var jpegQuality: CGFloat = 0.5
    private var lastCaptureTime: Date = .distantPast

    // MARK: - Configuration

    func configure(frameInterval: TimeInterval = 1.0, jpegQuality: CGFloat = 0.5) {
        self.frameInterval = frameInterval
        self.jpegQuality = jpegQuality
    }

    // MARK: - Registration (MUST complete before streaming)

    func startMonitoringRegistration() {
        let wearables = Wearables.shared
        registrationTask?.cancel()
        registrationTask = Task { @MainActor in
            for await state in wearables.registrationStateStream() {
                self.applyRegistrationState(state)
            }
        }
        applyRegistrationState(wearables.registrationState)
    }

    private func applyRegistrationState(_ state: RegistrationState) {
        switch state {
        case .registered:
            registrationState = "registered"
            isRegistered = true
            if case .error = connectionStatus { connectionStatus = .disconnected }
            print("[RayBan] Registered with Meta AI")
        case .registering:
            registrationState = "registering"
            print("[RayBan] Registration in progress...")
        case .available, .unavailable:
            registrationState = "unregistered"
            isRegistered = false
            print("[RayBan] Not registered (\(state.description))")
        }
    }

    func register() async {
        guard Wearables.shared.registrationState != .registered else {
            applyRegistrationState(.registered)
            print("[RayBan] Already registered")
            return
        }

        do {
            print("[RayBan] Starting registration with Meta AI...")
            connectionStatus = .connecting
            try await Wearables.shared.startRegistration()
        } catch {
            print("[RayBan] Registration error: \(error)")
            connectionStatus = .error("Registration failed: \(Self.describe(error))")
        }
    }

    // MARK: - FrameSource Implementation

    func start() throws {
        guard !isRunning, deviceSession == nil else { return }

        // Re-check registration state directly from SDK
        let currentState = Wearables.shared.registrationState
        applyRegistrationState(currentState)

        guard isRegistered else {
            print("[RayBan] Not registered (state: \(currentState.description)) — starting registration first")
            connectionStatus = .error("Tap 'Connect Glasses' in Settings to register with Meta AI first")
            Task { await register() }
            return
        }

        connectionStatus = .connecting
        startDeviceMonitoring()

        guard let selector = deviceSelector else { return }

        let session: DeviceSession
        do {
            session = try Wearables.shared.createSession(deviceSelector: selector)
        } catch {
            print("[RayBan] createSession failed: \(error)")
            connectionStatus = .error(Self.describe(error))
            return
        }
        deviceSession = session
        observeSession(session)

        do {
            print("[RayBan] Starting device session...")
            try session.start()
        } catch {
            print("[RayBan] session.start() failed: \(error)")
            connectionStatus = .error(Self.describe(error))
            teardown()
        }
    }

    func stop() {
        camera?.stop()
        deviceSession?.stop()
        teardown()
        glassesName = "Not Connected"
        hasActiveDevice = false
        deviceMonitorTask?.cancel()
        deviceMonitorTask = nil
        deviceSelector = nil
    }

    func consumeFrame() -> Data? {
        return latestFrame
    }

    func cleanup() {
        stop()
        registrationTask?.cancel()
        registrationTask = nil
    }

    // MARK: - Device monitoring

    private func startDeviceMonitoring() {
        if deviceSelector == nil {
            deviceSelector = AutoDeviceSelector(wearables: Wearables.shared)
        }
        guard deviceMonitorTask == nil, let selector = deviceSelector else { return }

        deviceMonitorTask = Task { @MainActor [weak self] in
            for await deviceId in selector.activeDeviceStream() {
                guard let self else { return }
                self.hasActiveDevice = deviceId != nil
                if let deviceId, let device = Wearables.shared.deviceForIdentifier(deviceId) {
                    self.glassesName = device.nameOrId()
                    print("[RayBan] Active device: \(device.nameOrId()) (\(device.deviceType().rawValue))")
                } else if deviceId != nil {
                    self.glassesName = "Meta Glasses"
                } else {
                    self.glassesName = "No Device"
                    print("[RayBan] No active device")
                }
            }
        }
    }

    // MARK: - Session

    private func observeSession(_ session: DeviceSession) {
        let sessionID = ObjectIdentifier(session)

        session.statePublisher.listen { [weak self] state in
            Task { @MainActor [weak self] in
                self?.handleSessionState(state, sessionID: sessionID)
            }
        }.store(in: sessionTokens)

        session.errorPublisher.listen { [weak self] error in
            Task { @MainActor [weak self] in
                guard let self else { return }
                // Non-blocking compatibility warning: keep going.
                if error == .dwaOutOfStuRange {
                    print("[RayBan] Warning: glasses app version is outside the supported range; continuing")
                    return
                }
                let msg = Self.describe(error)
                print("[RayBan] Session error: \(msg)")
                self.connectionStatus = .error(msg)
            }
        }.store(in: sessionTokens)
    }

    private func handleSessionState(_ state: DeviceSessionState, sessionID: ObjectIdentifier) {
        guard let deviceSession, ObjectIdentifier(deviceSession) == sessionID else { return }
        print("[RayBan] Session state: \(state)")

        switch state {
        case .started:
            if camera == nil {
                Task { await self.beginStream(on: deviceSession) }
            }
        case .stopped:
            let hadError: Bool
            if case .error = connectionStatus { hadError = true } else { hadError = false }
            teardown()
            if !hadError { connectionStatus = .disconnected }
        case .idle, .starting, .paused, .stopping:
            if !isRunning { connectionStatus = .connecting }
        }
    }

    // MARK: - Camera stream

    private func beginStream(on session: DeviceSession) async {
        guard camera == nil, session.state == .started else { return }

        // Camera permission is granted in the Meta AI app.
        do {
            let status = try await Wearables.shared.checkPermissionStatus(.camera)
            print("[RayBan] Camera permission status: \(status)")
            if status != .granted {
                print("[RayBan] Requesting camera permission (opens Meta AI)...")
                let result = try await Wearables.shared.requestPermission(.camera)
                guard result == .granted else {
                    connectionStatus = .error("Camera permission denied. Grant it in the Meta AI app.")
                    return
                }
            }
        } catch {
            // Developer Mode can bypass the permission check; try anyway.
            print("[RayBan] Permission check error: \(error) — trying to stream anyway")
        }

        // Session may have changed while waiting for Meta AI.
        guard camera == nil, let current = deviceSession, current === session, session.state == .started else { return }

        let config = StreamConfiguration(videoCodec: .raw, resolution: .medium, frameRate: 24)
        do {
            guard let newCamera = try session.addCamera(config: config) else {
                connectionStatus = .error("Couldn't open the glasses camera. Try again.")
                return
            }
            camera = newCamera
            observeStream(newCamera.stream)
            print("[RayBan] Starting camera stream...")
            newCamera.stream.start()
        } catch {
            print("[RayBan] addCamera failed: \(error)")
            camera = nil
            connectionStatus = .error(Self.describe(error))
        }
    }

    private func observeStream(_ stream: MWDATCamera.Stream) {
        stream.statePublisher.listen { [weak self] state in
            Task { @MainActor [weak self] in
                guard let self else { return }
                print("[RayBan] Stream state: \(state)")
                switch state {
                case .streaming:
                    self.isRunning = true
                    self.connectionStatus = .connected
                case .stopped:
                    self.isRunning = false
                    self.camera = nil
                    if self.connectionStatus.isConnected { self.connectionStatus = .disconnected }
                case .waitingForDevice, .starting, .stopping, .paused:
                    if !self.isRunning { self.connectionStatus = .connecting }
                }
            }
        }.store(in: streamTokens)

        stream.videoFramePublisher.listen { [weak self] videoFrame in
            let image = videoFrame.makeUIImage()
            Task { @MainActor [weak self] in
                guard let self, let uiImage = image else { return }

                // Always update preview
                self.latestImage = uiImage
                self.frameCount += 1

                // Throttle JPEG for Claude
                let now = Date()
                if now.timeIntervalSince(self.lastCaptureTime) >= self.frameInterval {
                    self.lastCaptureTime = now
                    if let jpegData = uiImage.jpegData(compressionQuality: self.jpegQuality) {
                        self.latestFrame = jpegData
                    }
                }
            }
        }.store(in: streamTokens)

        stream.errorPublisher.listen { [weak self] error in
            Task { @MainActor [weak self] in
                guard let self else { return }
                let msg = Self.describe(error)
                print("[RayBan] Stream error: \(msg)")
                self.connectionStatus = .error(msg)
            }
        }.store(in: streamTokens)
    }

    // MARK: - Teardown

    private func teardown() {
        let oldSessionTokens = sessionTokens
        let oldStreamTokens = streamTokens
        Task {
            await oldStreamTokens.cancelAll()
            await oldSessionTokens.cancelAll()
        }
        sessionTokens = ListenerTokenBag()
        streamTokens = ListenerTokenBag()
        camera = nil
        deviceSession = nil
        isRunning = false
        if connectionStatus.isConnected { connectionStatus = .disconnected }
        latestFrame = nil
        latestImage = nil
    }

    // MARK: - Error Formatting

    private static func describe(_ error: Error) -> String {
        if let e = error as? StreamError { return describe(e) }
        if let e = error as? DeviceSessionError { return describe(e) }
        if let e = error as? RegistrationError, case .metaAINotInstalled = e {
            return "Install the Meta AI app and pair your glasses first."
        }
        if let e = error as? DatError { return e.description }
        return error.localizedDescription
    }

    private static func describe(_ error: StreamError) -> String {
        switch error {
        case .deviceNotFound: return "Glasses not found. Power on and open the hinges."
        case .deviceNotConnected: return "Glasses disconnected. Check Bluetooth and Meta AI."
        case .permissionDenied: return "Camera permission denied. Grant it in the Meta AI app."
        case .hingesClosed: return "Open the glasses hinges to stream."
        case .thermalHot: return "Glasses are too hot. Let them cool down."
        case .batteryLow: return "Glasses battery is too low to stream."
        case .peakPowerLimit: return "Glasses hit their power limit. Try again shortly."
        case .timeout: return "Connection timed out. Try again."
        case .videoStreamingError: return "Video stream failed. Try again."
        default: return error.description
        }
    }

    private static func describe(_ error: DeviceSessionError) -> String {
        switch error {
        case .noEligibleDevice: return "No glasses found. Make sure they're paired in Meta AI, powered on and nearby."
        case .notRegistered: return "Not registered with Meta AI. Tap 'Connect Glasses' in Settings."
        case .datAppOnTheGlassesUpdateRequired: return "Your glasses need an update. Open Meta AI to update them."
        case .insufficientSDKVersion: return "Meta AI needs a newer app build. Update VisionClaude."
        case .dwaUnavailable: return "Glasses app is unavailable. Update Meta AI and your glasses."
        case .sessionAlreadyExists: return "A glasses session is already running. Stop it and try again."
        case .thermalCritical, .thermalEmergency: return "Glasses are too hot. Let them cool down."
        case .batteryCritical: return "Glasses battery is too low."
        default: return error.description
        }
    }
}
