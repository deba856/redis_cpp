<<<<<<< HEAD
# C++ Redis Server from Scratch

![C++](https://img.shields.io/badge/c++-%2300599C.svg?style=for-the-badge&logo=c%2B%2B&logoColor=white)
![CMake](https://img.shields.io/badge/CMake-%23008FBA.svg?style=for-the-badge&logo=cmake&logoColor=white)
![Linux](https://img.shields.io/badge/Linux-FCC624?style=for-the-badge&logo=linux&logoColor=black)

A high-performance, custom-built Redis-compatible in-memory data structure store written entirely in C++23. 

This project was built to explore advanced systems engineering concepts, including custom network protocol parsing, asynchronous non-blocking I/O, master-replica state synchronization, and complex data structure implementation. 


## Key Features

###  Networking & Core Architecture
* **Custom RESP Parser:** Serializes and deserializes raw network bytes into C++ data structures using the REdis Serialization Protocol (RESP).
* **Asynchronous Event Loop:** Utilizes a single-threaded `poll()` event loop to multiplex and handle multiple concurrent TCP client connections without blocking the server.
* **Cooperative Blocking:** Implements custom non-thread-blocking waiting mechanisms for commands like `BLPOP` and `XREAD BLOCK`, allowing the server to serve other clients while connections wait for data.

### Data Structures & Storage
* **Strings:** Standard key-value storage with lazy-evaluated Time-to-Live (TTL) expiry (`EX`/`PX`).
* **Lists:** Backed by `std::deque` for fast `LPUSH`, `RPUSH`, `LPOP`, `LRANGE`, `LLEN`, and blocking `BLPOP`.
* **Streams:** Append-only log data structures supporting `XADD`, `XRANGE`, and `XREAD`.
* **Sorted Sets (ZSETs):** Backed by a dual `std::set` and `std::unordered_map` architecture for O(1) lookups and O(log N) sorted access (`ZADD`, `ZRANGE`, `ZRANK`, `ZCARD`, `ZSCORE`, `ZREM`).
* **RDB Persistence:** A custom binary parser that reads, decodes, and loads standard `.rdb` database snapshot files into memory on startup.

### Advanced Capabilities
* **Master/Replica Sync:** Full replication handshake (`PSYNC`, `REPLCONF`), live write-command propagation, and exact byte-offset tracking (`WAIT`).
* **Geospatial Processing:** Implements 52-bit Geohashing and the Haversine formula for `GEOADD`, `GEOPOS`, `GEODIST`, and radius-based `GEOSEARCH`.
* **Transactions:** Command queueing system supporting `MULTI`, `EXEC`, and `DISCARD`.
* **Pub/Sub:** Real-time channel subscription and message broadcasting via `SUBSCRIBE` and `PUBLISH`.
* **Security (ACL):** Stateful client authentication (`AUTH`, `ACL SETUSER`, `ACL WHOAMI`) secured by OpenSSL SHA-256 password hashing.

---

##  How It Works

### The `poll()` Event Loop
Instead of spawning a new OS thread for every client (which uses heavy resources), this server uses a single-threaded multiplexing architecture. The `poll()` system call monitors the master listening socket and all active client sockets simultaneously. When a socket has data ready to read, the server wakes up, parses the exact byte length of the RESP command, executes it, and goes right back to listening.

### Master/Replica Propagation
When booted with the `--replicaof` flag, the server switches to Replica mode. It establishes a background socket connection to the Master, completes a multi-step capability handshake, and downloads a full RDB snapshot. From there, it enters a silent loop, processing and acknowledging (`GETACK`) raw RESP byte streams sent by the Master to maintain perfectly synchronized state.



## Prerequisites & Installation

To build and run this server locally, you will need a Linux environment (Ubuntu/WSL recommended):

```bash
# Install the C++ compiler, CMake, and OpenSSL libraries
sudo apt update
sudo apt install build-essential cmake libssl-dev redis-tools -y

# Build & Run
# Compile the server natively:

# Bash
# g++ -std=c++2b src/*.cpp -o redis_server -lssl -lcrypto -lpthread
# Start the Master Server:

# Bash
# ./redis_server --port 6379
# Start a Replica Server (in a new terminal):

# Bash
# ./redis_server --port 6380 --replicaof "127.0.0.1 6379"
# Interactive Usage Guide
# Once the server is running, open a new terminal and connect using the official Redis CLI:

# Bash
# redis-cli -p 6379
# Try out these command sequences to test the engine:

# 1. Basic Operations & Expiry

# Plaintext
# > PING
# PONG
# > ECHO "Server is live!"
# "Server is live!"
# > SET mission "Complete" EX 3
# OK
# > GET mission
# "Complete"
# # Wait 3 seconds...
# > GET mission
# (nil)

# 2. Geospatial Math
# Plaintext
# > GEOADD cities 2.294469 48.858462 "Paris" 11.503038 48.164271 "Munich"
# (integer) 2
# > GEODIST cities Paris Munich
# "682477.7582"

# 3. Stateful Authentication (ACL)
# Plaintext
# > ACL SETUSER default >securepassword
# OK
# > GET mission
# (error) NOAUTH Authentication required.
# > AUTH default securepassword
# OK
# > SET mission "Authenticated!"
# OK

# 4. Transactions
# Plaintext
# > MULTI
# OK
# > SET score 10
# QUEUED
# > INCR score
# QUEUED
# > EXEC
# 1) OK
# 2) (integer) 11

# 5. Security (ACL & OpenSSL)
# Finally, let's lock the server down and test SHA-256 hashing:

# Plaintext
# ACL WHOAMI
# ACL SETUSER default >securepassword
# Now try to run a normal command:

# Plaintext
# GET a
# (It should violently reject you with (error) NOAUTH Authentication required.!)

# Now log back in using the password you just hashed:

# Plaintext
# AUTH default securepassword
# GET a
