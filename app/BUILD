load("@grpc//bazel:cc_grpc_library.bzl", "cc_grpc_library")

proto_library(
    name = "pubsub_proto",
    srcs = ["pubsub.proto"],
)

cc_proto_library(
    name = "pubsub_cc_proto",
    deps = [":pubsub_proto"],    
)

cc_grpc_library(
    name = "pubsub_cc_grpc",
    srcs = [":pubsub_proto"],
    grpc_only = True,
    deps = [":pubsub_cc_proto"],
)

cc_binary(
    name = "client",
    srcs = ["client.cpp"],
    deps = [
        ":pubsub_cc_grpc",
        "@grpc//:grpc++",
    ],
)

cc_binary(
    name = "server",
    srcs = ["server.cpp"],
    deps = [
        ":pubsub_cc_grpc",
        "@grpc//:grpc++",
    ],
)