# Golang Demo with AWS Glue Schema Registry and Kafka

This demo shows how to use AWS Glue Schema Registry (GSR) with Protocol Buffers and Kafka in Go, using the kafka-go library.

## Features

- Protobuf Schema Generation: Generate Go files from .proto definitions
- GSR Integration: Serialization and deserialization using AWS Glue Schema Registry
- Kafka Integration: Producer and consumer using kafka-go library
- Command Line Interface: Configurable via command line arguments
- Multi-topic Support: Handle both User and Order message types

## Project Structure

```
├── cmd/
│   ├── producer/        # Producer application
│   └── consumer/        # Consumer application
├── pkg/
│   ├── config/          # Configuration management
│   └── proto/           # Generated protobuf files
├── protos/              # Protobuf schema definitions
├── data/                # Sample JSON data files
└── go.mod
```

## Prerequisites

- Go 1.20+
- Protocol Buffers compiler (`protoc`)
- Kafka running locally or accessible remotely
- AWS credentials configured (for GSR)
- AWS Glue Schema Registry set up

## Quick Start

### 1. Generate Protobuf Files

```bash
go generate ./pkg/proto
```

### 2. Run the Producer

```bash
# Using defaults (localhost:9092, user-events, order-events topics)
go run cmd/producer/main.go

# With flags
go run cmd/producer/main.go \
  -brokers=localhost:9092 \
  -user-topic=users \
  -order-topic=orders \
  -config=./gsr.properties
```

### 3. Run the Consumer
The consumer for this demo has a short timeout. Can be adjusted in the consumer main.go file.
```bash
# Using defaults
go run cmd/consumer/main.go

# Custom configuration
go run cmd/consumer/main.go \
  -brokers=localhost:9092 \
  -user-topic=users \
  -order-topic=orders \
  -group-id=my-consumer-group \
  -config=./gsr.properties
```

Neither command has a region flag. Set the region in the GSR config file.
Without it, the usual AWS environment settings apply.

## Command Line Options

### Producer

- `-brokers`: Kafka brokers (comma-separated) - default: `localhost:9092`
- `-user-topic`: Topic for user messages - default: `user-events`
- `-order-topic`: Topic for order messages - default: `order-events`
- `-config`: path to the gsr serde config file - default `./gsr.properties`

### Consumer

- `-brokers`: Kafka brokers (comma-separated) - default: `localhost:9092`
- `-user-topic`: Topic for user messages - default: `user-events`
- `-order-topic`: Topic for order messages - default: `order-events`
- `-group-id`: Consumer group ID - default: `gsr-demo-consumer`
- `-config`: path to the gsr serde config file - default `./gsr.properties`

## How It Works

### Producer

1. Protobuf Configuration: Creates GSR configuration with message descriptors using protobuf reflection
2. GSR Serialization: Uses `serializer.NewSerializer()` following the integration test pattern
3. Data Processing: Reads JSON data files and converts to protobuf messages
4. Kafka Publishing: Sends GSR-encoded messages to Kafka topics

### Consumer

1. GSR Deserialization: Uses `deserializer.NewDeserializer()` for each message type
2. Dynamic Message Handling: Deserializes GSR-encoded data to dynamic protobuf messages
3. Type Conversion: Converts dynamic messages to concrete types using marshal/unmarshal pattern
4. Multi-topic Consumption: Reads the user topic and the order topic concurrently. Each topic has its own deserializer, and a failure in one reader stops the other.

### GSR Integration Pattern

Example usage

```go
// Load the key=value settings from gsr.properties
gsrConfig, err := config.LoadGSRConfig("./gsr.properties")

// The serializer takes the message type from each message.
serializerConfig := config.ProtobufConfiguration(gsrConfig, nil)
gsrSerializer, err := serializer.NewSerializer(serializerConfig)

// The deserializer needs the descriptor of the message type it builds.
messageDescriptor := message.ProtoReflect().Descriptor()
deserializerConfig := config.ProtobufConfiguration(gsrConfig, messageDescriptor)
gsrDeserializer, err := deserializer.NewDeserializer(deserializerConfig)
```

## Data Format

The demo expects JSON data files in the `data/` directory:

- `data/users.json`: Array of user objects
- `data/orders.json`: Array of order objects

## AWS Setup

Ensure you have:

1. AWS credentials configured (through the AWS command line or environment variables)
2. AWS Glue Schema Registry set up in your region
3. Appropriate permissions to read/write schemas

## Troubleshooting

### Common Issues

1. Import errors: Run `go mod tidy` to resolve dependencies
2. Protobuf generation: Ensure `protoc` is installed and in PATH
3. AWS permissions: Check Glue Schema Registry permissions in the AWS console. Also confirm that credentials are in environment variables or in the `~/.aws/` directory
4. Kafka connectivity: Verify Kafka is running and accessible

### Debugging

- Enable verbose logging by modifying log levels in the code
- Check AWS CloudWatch logs for GSR-related issues
- Use Kafka tools to verify topic creation and message delivery

## Development

### Adding New Message Types

1. Add .proto file to `protos/` directory
2. Update `pkg/proto/generate.go` with new proto file
3. Run `go generate ./pkg/proto`
4. Add serialization/deserialization logic in producer/consumer
5. Create corresponding JSON data file

# Dockerized Demo

If you do not have golang set up locally we have a dockerized environment.

You can run it through

`docker compose up --build --force-recreate --abort-on-container-exit`

example.env is where you can put values for variables you want available in the docker environment.
