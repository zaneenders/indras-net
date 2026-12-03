import Slate

enum DemoDashboardAction: Hashable, Sendable {
  case enqueue, addWorker, removeWorker
  case addVoter(slots: Int)
  case removeVoter, failover

  fileprivate var label: String {
    switch self {
    case .enqueue: "N  Create job"
    case .addWorker: "W  Add dedicated worker"
    case .removeWorker: "X  Stop dedicated worker"
    case .addVoter: "+  Add voter"
    case .removeVoter: "-  Remove voter"
    case .failover: "F  Stop leader"
    }
  }

  fileprivate var progress: String {
    switch self {
    case .enqueue: "Committing a new packing job…"
    case .addWorker: "Starting a dedicated worker…"
    case .removeWorker: "Stopping a dedicated worker…"
    case .addVoter: "Adding a replica and waiting for its membership to commit…"
    case .removeVoter: "Waiting for the voter removal to commit…"
    case .failover: "Stopping the leader and waiting for an election…"
    }
  }
}

struct DemoDashboardSnapshot: Codable, Sendable {
  let summary: String
  let replicas: [String]
  let workers: [String]
  let jobs: [String]
  let log: [String]
}

@MainActor
func runDemoDashboard(
  read: @escaping @Sendable () async throws -> DemoDashboardSnapshot,
  perform: @escaping @Sendable (DemoDashboardAction) async throws -> String
) async throws {
  var screen = DemoDashboard(read: read, perform: perform)
  let session = ScreenSession(maximumOutputBytes: 4 * 1_048_576, taskCapacity: 2)
  do {
    try await session.run(
      application: &screen, inputFileDescriptor: 0, outputFileDescriptor: 1, signalHandling: .unchanged)
  } catch ScreenApplicationError.cancelled { return }
}

private enum DashboardControl: Hashable {
  case action(DemoDashboardAction)
  case cycleVoterSlots
  case quit
}

@MainActor private final class DemoDashboard: ScreenApplication {
  private let read: @Sendable () async throws -> DemoDashboardSnapshot
  private let perform: @Sendable (DemoDashboardAction) async throws -> String
  private let controls = HitMap<DashboardControl>(capacity: 8)
  private weak var session: ScreenSession?
  private var snapshot: DemoDashboardSnapshot?
  private var readError: String?
  private var pending: DemoDashboardAction?
  private var feedback = ""
  private var actionFailed = false
  private var logOffset = 0
  private var voterSlots = 0

  init(
    read: @escaping @Sendable () async throws -> DemoDashboardSnapshot,
    perform: @escaping @Sendable (DemoDashboardAction) async throws -> String
  ) {
    self.read = read
    self.perform = perform
  }

  static var configuration: ScreenApplicationConfiguration {
    ScreenApplicationConfiguration(
      maximumSize: TerminalSize(columns: 320, rows: 120), viewportOverflow: .clip,
      mouseTracking: true, enhancedKeyboard: true, kittyGraphicsQueryID: nil,
      capabilities: TerminalCapabilities(color: .trueColor, unicode: .grapheme), maximumPasteBytes: 1024,
      layoutBudget: LayoutBudget(nodeCapacity: 4096, maximumBlockVisits: 16_384))
  }

  func start(in session: ScreenSession) {
    self.session = session
    precondition(
      session.startTask(at: 0) { [self] in
        while !Task.isCancelled {
          do {
            let next = try await read()
            if logOffset > 0, let log = snapshot?.log, log.indices.contains(logOffset) {
              logOffset = next.log.firstIndex(of: log[logOffset]) ?? min(logOffset, max(0, next.log.count - 1))
            }
            snapshot = next
            readError = nil
          } catch {
            if Task.isCancelled { return }
            readError = String(describing: error)
          }
          session.invalidate()
          do { try await Task.sleep(for: .milliseconds(500)) } catch { return }
        }
      })
  }

  func event(_ event: borrowing ScreenEvent, copyBuffer: inout CopyBuffer) -> ScreenUpdate {
    switch event {
    case .mouse(let mouse):
      guard mouse.action == .press, mouse.button == .left, let hit = controls.hitTest(mouse) else { return .none }
      return activate(hit.id)
    case .key(let key, let modifiers):
      switch key {
      case .character("q"), .character("Q"), .escape, .control(.c): return .quit
      case .character("c") where modifiers.contains(.control): return .quit
      case .character("n"), .character("N"): return activate(.action(.enqueue))
      case .character("w"), .character("W"): return activate(.action(.addWorker))
      case .character("x"), .character("X"): return activate(.action(.removeWorker))
      case .character("s"), .character("S"): return activate(.cycleVoterSlots)
      case .character("+"), .character("="): return activate(.action(.addVoter(slots: voterSlots)))
      case .character("-"): return activate(.action(.removeVoter))
      case .character("f"), .character("F"): return activate(.action(.failover))
      case .down: logOffset = min(logOffset + 1, max(0, (snapshot?.log.count ?? 0) - 1))
      case .up: logOffset = max(0, logOffset - 1)
      case .home: logOffset = 0
      default: return .none
      }
      return .redraw
    default: return .none
    }
  }

  private func activate(_ control: DashboardControl) -> ScreenUpdate {
    if control == .quit { return .quit }
    guard pending == nil else { return .none }
    if control == .cycleVoterSlots {
      voterSlots = voterSlots == DemoWorker.maxSlots ? 0 : min(DemoWorker.maxSlots, max(1, voterSlots * 2))
      feedback =
        voterSlots == 0
        ? "The next voter will run Raft only."
        : "The next voter can run \(voterSlots) packing \(voterSlots == 1 ? "job" : "jobs") at once."
      actionFailed = false
      return .redraw
    }
    guard case .action(let action) = control, let session else { return .none }
    let started = session.startTask(at: 1) { [self] in
      do {
        feedback = try await perform(action)
      } catch {
        feedback = String(describing: error)
        actionFailed = true
      }
      pending = nil
      session.invalidate()
    }
    guard started else { return .none }
    pending = action
    actionFailed = false
    feedback = action.progress
    return .redraw
  }

  borrowing func render(in size: TerminalSize) -> some Block {
    DashboardView(
      size: size, snapshot: snapshot, readError: readError, controls: controls, busy: pending != nil,
      feedback: feedback, actionFailed: actionFailed, logOffset: logOffset, voterSlots: voterSlots)
  }
}

private struct DashboardView: Block {
  let size: TerminalSize
  let snapshot: DemoDashboardSnapshot?
  let readError: String?
  let controls: HitMap<DashboardControl>
  let busy: Bool
  let feedback: String
  let actionFailed: Bool
  let logOffset: Int
  let voterSlots: Int

  private var compactControls: Bool { size.columns < 79 }
  private var toolbarRows: Int { size.columns < 155 ? 2 : 1 }
  private var topologyHeight: Int {
    let rows = max(snapshot?.replicas.count ?? 0, snapshot?.workers.count ?? 0)
    return min(max(2, rows) + 2, max(4, size.rows / 3))
  }
  private var jobsHeight: Int { min(max(1, snapshot?.jobs.count ?? 0) + 2, max(3, min(10, size.rows / 4))) }
  private var logRows: Int { max(1, size.rows - topologyHeight - jobsHeight - 5 - toolbarRows) }

  var body: some Block {
    content.frame(width: .fill, height: .fill, alignment: .topLeading).background(Ink.background)
  }

  @BlockBuilder private var content: some Block {
    if size.columns < 54 || size.rows < 17 {
      Column(gap: 0, alignment: .topLeading) {
        line("INDRA / DURABLE JOBS", Ink.title)
        line("Enlarge to 54 columns and 17 rows", Ink.text)
        line("Q  Quit", Ink.muted)
      }
    } else {
      Column(gap: 0, alignment: .topLeading) {
        Row(gap: 1, alignment: .topLeading) {
          line("INDRA / DURABLE JOBS", Ink.title)
          Text(
            readError != nil ? "RECONNECTING" : snapshot == nil ? "CONNECTING" : "LIVE",
            style: readError == nil ? Ink.worker : Ink.warn)
        }.frame(width: .fill, height: .fixed(1), alignment: .topLeading)
        line(snapshot?.summary ?? "Reading cluster membership…", Ink.text)
        Row(gap: 1, alignment: .topLeading) {
          topologyPanel(
            "RAFT REPLICAS", rows: snapshot?.replicas ?? [], empty: "Discovering replicas…",
            accent: Ink.replica
          )
          .frame(width: size.columns < 60 ? .fixed(22) : .fill, height: .fill, alignment: .topLeading)
          topologyPanel(
            "WORKERS · JOB SLOTS", rows: snapshot?.workers ?? [],
            empty: snapshot == nil
              ? "Waiting for workers…"
              : size.columns < 70 ? "No workers online\nW adds one" : "No workers online · W adds one",
            accent: Ink.worker)
        }.frame(width: .fill, height: .fixed(topologyHeight), alignment: .topLeading)
        panel(
          "JOBS", rows: snapshot?.jobs ?? [], empty: "Press N or click Create job to queue a packing slip.",
          limit: jobsHeight - 2, accent: Ink.title
        ).frame(width: .fill, height: .fixed(jobsHeight), alignment: .topLeading)
        panel(
          "COMMITTED RAFT LOG", rows: Array((snapshot?.log ?? []).dropFirst(logOffset).prefix(logRows)),
          empty: "Waiting for committed entries…", limit: logRows, accent: Ink.replica
        ).frame(width: .fill, height: .fill, alignment: .topLeading)
        line(
          readError ?? (feedback.isEmpty ? "↑↓  Scroll log     Home  Latest entry" : feedback),
          readError != nil || actionFailed ? Ink.warn : busy ? Ink.title : Ink.muted)
        toolbar.frame(width: .fill, height: .fixed(toolbarRows), alignment: .topLeading)
      }.padding(horizontal: 1, vertical: 0)
    }
  }

  @BlockBuilder private var toolbar: some Block {
    if toolbarRows == 1 {
      Row(gap: 1, alignment: .topLeading) {
        workButtons
        clusterButtons
        quitButton
      }
    } else {
      Column(gap: 0, alignment: .topLeading) {
        Row(gap: 1, alignment: .topLeading) {
          workButtons
          quitButton
        }
        Row(gap: 1, alignment: .topLeading) { clusterButtons }
      }
    }
  }

  @BlockBuilder private var workButtons: some Block {
    button(.enqueue, compact: "N +Job")
    button(.addWorker, compact: "W +Worker-only")
    button(.removeWorker, compact: "X −Worker-only")
  }

  @BlockBuilder private var clusterButtons: some Block {
    let selector = compactControls ? "S Slots \(voterSlots)" : "S  Next voter slots \(voterSlots)"
    Text(" \(selector) ", style: busy ? Ink.disabledButton : Ink.secondaryButton)
      .hitRegion(DashboardControl.cycleVoterSlots, in: controls)
    button(.addVoter(slots: voterSlots), compact: "+ Voter")
    button(.removeVoter, compact: "- Voter")
    button(.failover, compact: "F Stop leader")
  }

  private var quitButton: some Block {
    Text(" Q Quit ", style: Ink.secondaryButton).hitRegion(DashboardControl.quit, in: controls)
  }

  private func button(_ action: DemoDashboardAction, compact: String) -> some Block {
    let style = busy ? Ink.disabledButton : action == .enqueue ? Ink.primaryButton : Ink.secondaryButton
    return Text(" \(compactControls ? compact : action.label) ", style: style).hitRegion(.action(action), in: controls)
  }

  private func line(_ value: String, _ style: Style) -> some Block {
    DashboardLine(value: value, style: style)
  }

  private func topologyPanel(_ title: String, rows: [String], empty: String, accent: Style) -> some Block {
    let limit = topologyHeight - 2
    let heading = rows.count > limit ? "\(title) \(limit)/\(rows.count)" : title
    return panel(heading, rows: rows, empty: empty, limit: limit, accent: accent)
  }

  private func panel(_ title: String, rows: [String], empty: String, limit: Int, accent: Style) -> some Block {
    let content =
      rows.isEmpty
      ? empty.split(separator: "\n").map { DashboardLine(value: String($0), style: Ink.muted) }
      : rows.prefix(limit).map { DashboardLine(value: $0, style: Ink.text) }
    return Column(gap: 0, alignment: .topLeading) { BlockList(content[...]) }
      .padding(horizontal: 1, vertical: 0)
      .frame(width: .fill, height: .fill, alignment: .topLeading)
      .border(" \(title) ", style: accent)
  }
}

private struct DashboardLine: Block, Sendable {
  let value: String
  let style: Style

  var body: some Block {
    Text(String(value.unicodeScalars.prefix(LayoutLimits.maximumTextScalars)), style: style)
      .frame(width: .fill, height: .fixed(1), alignment: .topLeading)
  }
}

private enum Ink {
  static let background = Color.rgb(16, 22, 29)
  static let text = style(.rgb(220, 231, 235), background, false)
  static let muted = style(.rgb(158, 173, 184), background, false)
  static let title = style(.rgb(108, 218, 219), background, true)
  static let replica = style(.rgb(141, 166, 218), background, false)
  static let worker = style(.rgb(130, 205, 169), background, false)
  static let warn = style(.rgb(241, 184, 115), background, false)
  static let primaryButton = style(background, .rgb(108, 218, 219), true)
  static let secondaryButton = style(.rgb(224, 235, 240), .rgb(44, 62, 78), true)
  static let disabledButton = style(.rgb(143, 158, 169), .rgb(35, 46, 56), false)

  private static func style(_ foreground: Color, _ background: Color, _ bold: Bool) -> Style {
    Style(foreground: foreground, background: background, bold: bold, dim: false, underlined: false, inverse: false)
  }
}
