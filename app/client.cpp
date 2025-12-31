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

using grpc::Channel;
using grpc::ClientContext;
using grpc::ClientReader;
using grpc::Status;

using pubsub::Broker;
using pubsub::PublishReply;
using pubsub::PublishRequest;
using pubsub::SubscribeReply;
using pubsub::SubscribeRequest;

class BrokerClient
{
public:
    BrokerClient(std::shared_ptr<Channel> channel)
        : stub_(Broker::NewStub(channel)) {}

    void Publish(const std::string &topic, const std::string &message)
    {
        PublishRequest request;
        request.set_topic(topic);
        request.set_message(message);

        PublishReply reply;

        ClientContext context;

        Status status = stub_->Publish(&context, request, &reply);

        // Act upon its status.
        if (status.ok())
        {
            std::cout << "Publish success\n";
        }
        else
        {
            std::cout << "Publish failed: ";
            std::cout << status.error_code() << ": " << status.error_message()
                      << std::endl;
        }
    }

    void Subscribe(const std::string &topic)
    {
        SubscribeRequest request;
        request.set_topic(topic);

        SubscribeReply reply;

        ClientContext context;

        std::unique_ptr<ClientReader<SubscribeReply>> reader(
            stub_->Subscribe(&context, request));

        while (reader->Read(&reply))
        {
            std::cout << "Subscribe update: " << reply.message() << std::endl;
        }

        std::cout << "No more updates." << std::endl;

        Status status = reader->Finish();
    }

private:
    std::unique_ptr<Broker::Stub> stub_;
};

int main(int argc, char **argv)
{
    std::string target_str = "localhost:1234";
    // We indicate that the channel isn't authenticated (use of
    // InsecureChannelCredentials()).
    BrokerClient Broker(
        grpc::CreateChannel(target_str, grpc::InsecureChannelCredentials()));

    if (argc < 2)
    {
        std::cout << "Usage: client <publish|subscribe> <topic> <message>" << std::endl;
        return 1;
    }

    std::string action = argv[1];
    std::string topic = argv[2];

    if (action == "publish")
    {
        std::string message = argv[3];
        Broker.Publish(topic, message);
    }
    else if (action == "subscribe")
    {
        Broker.Subscribe(topic);
    }

    return 0;
}