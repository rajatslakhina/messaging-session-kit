// swift-tools-version: 6.0
import PackageDescription

let package = Package(
    name: "messaging-session-kit",
    platforms: [
        .iOS(.v17),
        .macOS(.v14)
    ],
    products: [
        // Library only. There is deliberately NO executable/app target in this package.
        // The runnable demo lives in its own separate repository, in a real Demo.xcodeproj
        // that consumes this package by its published git URL — exactly like any other
        // external consumer would.
        .library(
            name: "MessagingSession",
            targets: ["MessagingSession"]
        )
    ],
    targets: [
        .target(
            name: "MessagingSession"
            // swift-tools-version 6.0 already selects the Swift 6 language mode,
            // so strict concurrency checking is on by default — no extra flags needed.
        ),
        .testTarget(
            name: "MessagingSessionTests",
            dependencies: ["MessagingSession"]
        )
    ]
)
