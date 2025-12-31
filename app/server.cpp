/*
 *
 * Copyright 2015 gRPC authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

#include <grpcpp/grpcpp.h>

#include <iostream>
#include <memory>
#include <string>

#include "grpc/pubsub.grpc.pb.h"

using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::ServerWriter;
using grpc::Status;

using pubsub::Broker;
using pubsub::PublishReply;
using pubsub::PublishRequest;
using pubsub::SubscribeReply;
using pubsub::SubscribeRequest;

#include <queue>
#include <mutex>
#include <condition_variable>

template <typename T>
class BoundedProducerConsumerQueue
{
public:
    BoundedProducerConsumerQueue(size_t capacity) : capacity_(capacity) {}

    void push(const T &item)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        // Wait if the queue is full
        not_full_cv_.wait(lock, [this]
                          { return queue_.size() < capacity_; });
        queue_.push(item);
        // Notify consumers that an item is available
        not_empty_cv_.notify_one();
    }

    T pop()
    {
        std::unique_lock<std::mutex> lock(mutex_);
        // Wait if the queue is empty
        not_empty_cv_.wait(lock, [this]
                           { return !queue_.empty(); });
        T item = queue_.front();
        queue_.pop();
        // Notify producers that space is available
        not_full_cv_.notify_one();
        return item;
    }

private:
    std::queue<T> queue_;
    std::mutex mutex_;
    std::condition_variable not_empty_cv_; // For consumers to wait on
    std::condition_variable not_full_cv_;  // For producers to wait on
    size_t capacity_;
};

// Logic and data behind the server's behavior.
class BrokerServiceImpl final : public Broker::Service
{
    Status Publish(ServerContext *context, const PublishRequest *request,
                   PublishReply *reply) override
    {
        std::cout << "Received publish request for topic: " << request->topic() << ", message: " << request->message() << std::endl;

        std::shared_ptr<CacheEntry> entry;

        {
            // TODO: use read/write locking
            std::unique_lock lock(cache_mutex_);

            auto iter = cache_.find(request->topic());
            if (iter == cache_.end())
            {
                auto [newIter, _] = cache_.emplace(request->topic(), std::make_shared<CacheEntry>());
                iter = newIter;
            }

            entry = iter->second;
        }

        {
            std::unique_lock<std::mutex> lock(entry->mtx);
            entry->value = request->message();
            entry->cv.notify_all();
        }

        return Status::OK;
    }

    Status Subscribe(ServerContext *context, const SubscribeRequest *request,
                     ServerWriter<SubscribeReply> *writer) override
    {
        std::cout << "Received subscribe request for topic: " << request->topic() << std::endl;

        std::shared_ptr<CacheEntry> entry;

        {
            // TODO: use read/write locking
            std::unique_lock lock(cache_mutex_);

            auto iter = cache_.find(request->topic());
            if (iter == cache_.end())
            {
                auto [newIter, _] = cache_.emplace(request->topic(), std::make_shared<CacheEntry>());
                iter = newIter;
            }

            entry = iter->second;
        }

        std::optional<std::string> value;

        {
            std::unique_lock<std::mutex> lock(entry->mtx);
            if (entry->value.has_value())
            {
                value = entry->value;
                SubscribeReply reply;
                reply.set_message(value.value());
                writer->Write(reply);
                std::cout << "Sent initial value: " << value.value() << std::endl;
            }
            else
            {
                std::cout << "No initial value available\n";
            }
        }

        while (true)
        {
            std::unique_lock<std::mutex> lock(entry->mtx);

            // TODO: add timeout
            entry->cv.wait(lock, [&]
                           { return entry->value != value; });

            value = entry->value;
            SubscribeReply reply;
            reply.set_message(value.value());
            bool status = writer->Write(reply);
            if (!status)
            {
                std::cout << "Connection closed" << std::endl;
                break;
            }
            std::cout << "Sent updated value: " << value.value() << std::endl;
        }

        return Status::OK;
    }

    struct CacheEntry
    {
        std::optional<std::string> value;
        std::mutex mtx;
        std::condition_variable cv;
    };

    std::map<std::string, std::shared_ptr<CacheEntry>> cache_;

    std::mutex cache_mutex_;
};

void RunServer(uint16_t port)
{
    std::string server_address = absl::StrFormat("0.0.0.0:%d", port);
    BrokerServiceImpl service;

    ServerBuilder builder;
    // Listen on the given address without any authentication mechanism.
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    // Register "service" as the instance through which we'll communicate with
    // clients. In this case it corresponds to an *synchronous* service.
    builder.RegisterService(&service);
    // Finally assemble the server.
    std::unique_ptr<Server> server(builder.BuildAndStart());
    std::cout << "Server listening on " << server_address << std::endl;

    // Wait for the server to shutdown. Note that some other thread must be
    // responsible for shutting down the server for this call to ever return.
    server->Wait();
}

int main(int argc, char **argv)
{
    RunServer(1234);
    return 0;
}