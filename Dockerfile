FROM gcc:14 AS builder
RUN apt-get update && apt-get install -y cmake make && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY . .
RUN cmake -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j4

FROM debian:bookworm-slim
WORKDIR /app
COPY --from=builder /app/build/queueforge_broker /usr/local/bin/queueforge_broker
EXPOSE 9092 8080
CMD ["queueforge_broker"]
