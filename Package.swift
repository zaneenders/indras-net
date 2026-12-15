// swift-tools-version: 6.4
import PackageDescription

let sharedSwiftSettings: [SwiftSetting] = [
  .strictMemorySafety(),
  .treatAllWarnings(as: .error),
  .enableExperimentalFeature("Lifetimes"),
  .enableUpcomingFeature("MemberImportVisibility"),
  .enableUpcomingFeature("InternalImportsByDefault"),
  .enableUpcomingFeature("ExistentialAny"),
  .enableUpcomingFeature("ApproachableConcurrency"),
  .treatWarning("ExplicitSendable", as: .error)
]

let networkingSwiftSettings = sharedSwiftSettings + [.treatWarning("EmbeddedRestrictions", as: .error)]

let package = Package(
  name: "IndrasNet",
  platforms: [.macOS(.v27)],
  products: [
    .library(name: "SetuCore", targets: ["SetuCore"]),
    .library(name: "IndraClient", targets: ["IndraClient"]),
    .library(name: "IndraNode", targets: ["IndraNode"]),
    .executable(name: "indra", targets: ["IndraCLI"])
  ],
  dependencies: [
    .package(url: "https://github.com/apple/swift-nio.git", from: "2.105.0"),
    .package(url: "https://github.com/apple/swift-log.git", from: "1.17.0"),
    .package(url: "https://github.com/apple/swift-argument-parser.git", from: "1.6.0"),
    .package(url: "https://github.com/apple/swift-configuration.git", from: "1.5.0", traits: []),
    .package(url: "https://github.com/swift-server/swift-service-lifecycle", from: "2.13.0"),
    .package(url: "https://github.com/apple/swift-system.git", from: "1.7.0"),
    .package(url: "https://github.com/apple/swift-cluster-membership.git", from: "0.4.0"),
    .package(url: "https://github.com/apple/swift-collections.git", from: "1.7.6"),
    .package(url: "https://github.com/swiftlang/swift-subprocess.git", from: "1.0.2"),
    .package(url: "https://github.com/apple/swift-crypto.git", from: "5.0.0"),
    .package(url: "https://github.com/brokenhandsio/swift-cbor.git", exact: "1.0.0-rc.1"),
    .package(url: "https://github.com/apple/swift-profile-recorder.git", .upToNextMinor(from: "0.3.24")),
    .package(url: "https://github.com/swiftlang/swift-docc-plugin.git", from: "1.5.0"),
    .package(url: "ssh://git@github.com/zaneenders/slate.git", revision: "3ea077821bbdd1bbb51e0cc10430302421be6e6c")
  ],
  targets: [
    .target(
      name: "SetuCore",
      dependencies: [
        .product(name: "Crypto", package: "swift-crypto"),
        .product(name: "NIOCore", package: "swift-nio")
      ],
      swiftSettings: sharedSwiftSettings
    ),
    .testTarget(
      name: "SetuCoreTests",
      dependencies: ["SetuCore", .product(name: "NIOCore", package: "swift-nio")],
      swiftSettings: sharedSwiftSettings
    ),
    .target(
      name: "BTree",
      dependencies: [
        .product(name: "CBOR", package: "swift-cbor"),
        .product(name: "Crypto", package: "swift-crypto"),
        .product(name: "Logging", package: "swift-log"),
        .product(name: "NIOCore", package: "swift-nio"),
        .product(name: "SystemPackage", package: "swift-system"),
        .product(name: "_NIOFileSystem", package: "swift-nio")
      ],
      swiftSettings: networkingSwiftSettings
    ),
    .testTarget(
      name: "BTreeTests",
      dependencies: [
        "BTree",
        .product(name: "CBOR", package: "swift-cbor"),
        .product(name: "NIOCore", package: "swift-nio"),
        .product(name: "_NIOFileSystem", package: "swift-nio")
      ],
      swiftSettings: sharedSwiftSettings
    ),
    .executableTarget(
      name: "BTreeBenchmarks",
      dependencies: [
        "BTree",
        .product(name: "ArgumentParser", package: "swift-argument-parser"),
        .product(name: "NIOCore", package: "swift-nio"),
        .product(name: "_NIOFileSystem", package: "swift-nio"),
        .product(name: "ProfileRecorder", package: "swift-profile-recorder")
      ],
      path: "Benchmarks/BTreeBenchmarks",
      swiftSettings: sharedSwiftSettings
    ),
    .executableTarget(
      name: "IndraDemo",
      dependencies: [
        "IndraNode", "IndraRaft",
        .product(name: "Slate", package: "slate"),
        .product(name: "ArgumentParser", package: "swift-argument-parser"),
        .product(name: "UnixSignals", package: "swift-service-lifecycle"),
        .product(name: "_NIOFileSystem", package: "swift-nio")
      ],
      path: "Examples/IndraDemo",
      swiftSettings: sharedSwiftSettings
    ),
    .target(
      name: "IndraClient",
      dependencies: ["IndraBlob", "IndraRaft", "IndraRuntime"],
      swiftSettings: sharedSwiftSettings
    ),
    .target(
      name: "IndraNode",
      dependencies: ["IndraBlob", "IndraHealth", "IndraRaft", "IndraRuntime", "IndraSetu"],
      swiftSettings: sharedSwiftSettings
    ),
    .target(
      name: "IndraBlob",
      dependencies: [
        "SetuCore",
        "IndraRuntime", "TCPActorSystem",
        .product(name: "Crypto", package: "swift-crypto"),
        .product(name: "NIOCore", package: "swift-nio"),
        .product(name: "SystemPackage", package: "swift-system"),
        .product(name: "_NIOFileSystem", package: "swift-nio")
      ],
      swiftSettings: sharedSwiftSettings
    ),
    .testTarget(
      name: "IndraBlobTests",
      dependencies: [
        "IndraNode", "TCPActorSystem", "SetuCore", .product(name: "NIOCore", package: "swift-nio"),
        .product(name: "_NIOFileSystem", package: "swift-nio")
      ],
      swiftSettings: sharedSwiftSettings
    ),
    .target(
      name: "IndraRuntime",
      dependencies: [
        "SetuCore",
        "BTree", "Networking", "TCPActorSystem",
        .product(name: "Configuration", package: "swift-configuration"),
        .product(name: "SWIM", package: "swift-cluster-membership"),
        .product(name: "ClusterMembership", package: "swift-cluster-membership"),
        .product(name: "NIOCore", package: "swift-nio"),
        .product(name: "_NIOFileSystem", package: "swift-nio"),
        .product(name: "SystemPackage", package: "swift-system"),
        .product(name: "DequeModule", package: "swift-collections")
      ],
      swiftSettings: sharedSwiftSettings,
      plugins: [.plugin(name: "GitBuildPlugin")]
    ),
    .executableTarget(
      name: "IndraCLI",
      dependencies: [
        "IndraNode", "IndraBlob", "IndraHealth", "IndraMonitor", "IndraRaft", "IndraSetu", "TCPActorSystem",
        .product(name: "ArgumentParser", package: "swift-argument-parser"),
        .product(name: "_NIOFileSystem", package: "swift-nio"),
        .product(name: "UnixSignals", package: "swift-service-lifecycle")
      ],
      swiftSettings: sharedSwiftSettings
    ),
    .target(
      name: "RaftCore",
      dependencies: [.product(name: "OrderedCollections", package: "swift-collections")],
      swiftSettings: sharedSwiftSettings
    ),
    .testTarget(
      name: "RaftCoreTests",
      dependencies: ["RaftCore", .product(name: "OrderedCollections", package: "swift-collections")],
      swiftSettings: sharedSwiftSettings
    ),
    .target(
      name: "IndraRaft",
      dependencies: [
        "SetuCore",
        "BTree", "IndraRuntime", "RaftCore", "TCPActorSystem",
        .product(name: "ArgumentParser", package: "swift-argument-parser"),
        .product(name: "Crypto", package: "swift-crypto"),
        .product(name: "DequeModule", package: "swift-collections"),
        .product(name: "NIOCore", package: "swift-nio"),
        .product(name: "OrderedCollections", package: "swift-collections"),
        .product(name: "SystemPackage", package: "swift-system"),
        .product(name: "_NIOFileSystem", package: "swift-nio")
      ],
      exclude: ["AGENTS.md"],
      swiftSettings: sharedSwiftSettings
    ),
    .testTarget(
      name: "IndraRaftTests",
      dependencies: [
        "SetuCore",
        "BTree", "IndraRuntime", "IndraRaft", "Networking", "RaftCore", "TCPActorSystem",
        .product(name: "NIOCore", package: "swift-nio"),
        .product(name: "OrderedCollections", package: "swift-collections"),
        .product(name: "_NIOFileSystem", package: "swift-nio")
      ],
      swiftSettings: sharedSwiftSettings
    ),
    .target(
      name: "IndraHealth",
      dependencies: [
        "IndraRuntime", "TCPActorSystem",
        .product(name: "SystemPackage", package: "swift-system"),
        .product(name: "_NIOFileSystem", package: "swift-nio")
      ],
      swiftSettings: sharedSwiftSettings
    ),
    .target(
      name: "IndraSetu",
      dependencies: [
        "SetuCore",
        "IndraRuntime", "TCPActorSystem",
        .product(name: "ArgumentParser", package: "swift-argument-parser"),
        .product(name: "NIOCore", package: "swift-nio"),
        .product(name: "_NIOFileSystem", package: "swift-nio")
      ],
      swiftSettings: sharedSwiftSettings
    ),
    .target(
      name: "IndraMonitor",
      dependencies: [
        "SetuCore", "BTree", "IndraRaft", "IndraRuntime", "TCPActorSystem", .product(name: "Slate", package: "slate")
      ],
      swiftSettings: sharedSwiftSettings
    ),
    .testTarget(
      name: "IndraMonitorTests",
      dependencies: [
        "SetuCore",
        "IndraMonitor", "IndraRaft", "IndraRuntime", "TCPActorSystem", .product(name: "Slate", package: "slate")
      ],
      swiftSettings: sharedSwiftSettings
    ),
    .plugin(name: "GitBuildPlugin", capability: .buildTool()),
    .executableTarget(
      name: "IndraJobTestNode",
      dependencies: [
        "IndraNode",
        .product(name: "UnixSignals", package: "swift-service-lifecycle")
      ],
      path: "Tests/IndraJobTestNode",
      swiftSettings: sharedSwiftSettings
    ),
    .testTarget(
      name: "IndraNodeTests",
      dependencies: [
        "SetuCore",
        "IndraClient", "IndraNode", "IndraHealth", "IndraJobTestNode", "IndraMonitor", "IndraRaft", "IndraRuntime",
        "IndraSetu",
        "TCPActorSystem", "Networking",
        .product(name: "Configuration", package: "swift-configuration"),
        .product(name: "NIOCore", package: "swift-nio"),
        .product(name: "Subprocess", package: "swift-subprocess"),
        .product(name: "SystemPackage", package: "swift-system"),
        .product(name: "_NIOFileSystem", package: "swift-nio")
      ],
      swiftSettings: sharedSwiftSettings
    ),
    .target(
      name: "Networking",
      dependencies: [
        .product(name: "NIOCore", package: "swift-nio"),
        .product(name: "NIOPosix", package: "swift-nio")
      ],
      swiftSettings: networkingSwiftSettings
    ),
    .target(
      name: "TCPActorSystem",
      dependencies: [
        "SetuCore",
        "Networking",
        .product(name: "Logging", package: "swift-log"),
        .product(name: "SystemPackage", package: "swift-system"),
        .product(name: "NIOPosix", package: "swift-nio"),
        .product(name: "NIOCore", package: "swift-nio")
      ],
      swiftSettings: sharedSwiftSettings
    ),
    .testTarget(
      name: "TCPActorSystemTests",
      dependencies: ["SetuCore", "TCPActorSystem", "Networking", .product(name: "NIOCore", package: "swift-nio")],
      swiftSettings: sharedSwiftSettings
    ),
    .testTarget(
      name: "NetworkingTests",
      dependencies: [
        "Networking",
        .product(name: "NIOCore", package: "swift-nio"),
        .product(name: "NIOEmbedded", package: "swift-nio"),
        .product(name: "NIOPosix", package: "swift-nio")
      ],
      swiftSettings: networkingSwiftSettings
    )
  ]
)
