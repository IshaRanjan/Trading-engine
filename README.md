# CMT Trading Engine

![Java](https://img.shields.io/badge/Java-17%2B-orange)
![React](https://img.shields.io/badge/React-Vite-blue)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-Streaming-black)
![MySQL](https://img.shields.io/badge/MySQL-8-lightblue)
![FIX](https://img.shields.io/badge/FIX-4.4-green)
![Build](https://github.com/IshaRanjan/Trading-engine/actions/workflows/lab2-tests.yml/badge.svg)
![License](https://img.shields.io/badge/License-MIT-yellow)

A real-time electronic trading engine built using **Java, QuickFIX/J, MySQL, Apache Kafka, WebSocket, React, and Python**.

The system simulates the core workflow of an electronic trading platform: receiving FIX orders, maintaining an order book, matching buy and sell orders, generating executions, persisting trading data, publishing market-data events, and displaying everything through a real-time web dashboard.

---

## Table of Contents

- [Quick Start](#quick-start)
- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Technology Stack](#technology-stack)
- [Project Structure](#project-structure)
- [System Components](#system-components)
- [FIX 4.4 Order Entry](#fix-44-order-entry)
- [Order Processing Flow](#order-processing-flow)
- [Order Book and Matching Engine](#order-book-and-matching-engine)
- [Order Lifecycle](#order-lifecycle)
- [Database](#database)
- [Database Tables](#database-tables)
- [Asynchronous Persistence](#asynchronous-persistence)
- [Kafka LTP Streaming](#kafka-ltp-streaming)
- [WebSocket Communication](#websocket-communication)
- [React Dashboard](#react-dashboard)
- [Screenshots / Demo](#screenshots--demo)
- [Python Test Client](#python-test-client)
- [Stress Testing](#stress-testing)
- [Ports](#ports)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Configuration](#configuration)
- [Database Setup](#database-setup)
- [Kafka Setup](#kafka-setup)
- [Running the Backend](#running-the-backend)
- [Running the Frontend](#running-the-frontend)
- [Running the Test Client](#running-the-test-client)
- [Complete Local Workflow](#complete-local-workflow)
- [Example Order](#example-order)
- [Example Matching](#example-matching)
- [Troubleshooting](#troubleshooting)
- [Design Decisions](#design-decisions)
- [Testing Strategy](#testing-strategy)
- [Known Limitations](#known-limitations)
- [Future Improvements](#future-improvements)
- [Interview Explanation](#interview-explanation)
- [Contributing](#contributing)
- [License](#license)
- [Acknowledgments](#acknowledgments)
- [Contact](#contact)

---

## Quick Start

For those who just want to get the system running as fast as possible:

```bash
# 1. Clone
git clone https://github.com/IshaRanjan/Trading-engine.git
cd Trading-engine

# 2. Database
cd lab2
Get-Content .\schema.sql | mysql -u root -p
cd ..

# 3. Kafka (in its own terminal, from your Kafka install directory)
.\bin\windows\kafka-server-start.bat .\config\kraft\server.properties

# 4. Backend (in its own terminal)
cd lab2
mvn clean compile
mvn dependency:copy-dependencies
java -cp "target\classes;target\dependency\*" com.lab2.AppLauncher

# 5. Frontend (in its own terminal)
cd cmt-frontend
npm install
npm run dev
# -> open http://localhost:5173

# 6. Send test orders (in its own terminal)
python -m pip install simplefix
python .\stress_test\test_order.py
```

See [Complete Local Workflow](#complete-local-workflow) for the full four-terminal setup and [Configuration](#configuration) for environment details.

---

# Overview

The CMT Trading Engine is a local electronic trading system that accepts orders using the **FIX 4.4 protocol**.

A Python FIX client or another FIX-compatible client connects to the Java backend and sends orders.

The Java backend uses **QuickFIX/J** to handle the FIX session and process incoming messages.

Orders are then passed into an in-memory **OrderBook**, where compatible buy and sell orders are matched.

When an order is executed:

- The execution is stored in MySQL.
- Order status is updated.
- An audit event can be created.
- Last Traded Price (LTP) is published to Kafka.
- Real-time order/trade information is sent to the React dashboard through WebSocket.

The overall system is:

```text
                    FIX CLIENT
                        |
                        | FIX 4.4
                        v
              +-------------------+
              |    QuickFIX/J     |
              |   FIX Acceptor    |
              |      :9876        |
              +---------+---------+
                        |
                        v
              +-------------------+
              | OrderApplication  |
              |      Java         |
              +---------+---------+
                        |
                        v
              +-------------------+
              |    OrderBook      |
              | Matching Engine    |
              +---------+---------+
                        |
             +----------+----------+
             |          |          |
             v          v          v
          MySQL      Kafka      WebSocket
          :3306      :9092        :8081
             |          |          |
             |          |          v
             |          |     React Dashboard
             |          |
             |          v
             |      LTP Updates
             |
             v
       Orders / Executions /
       Audit Trail
```

## Architecture

The project consists of several independent but connected components.

```text
+-------------------------------------------------------+
|                    CMT SYSTEM                         |
+-------------------------------------------------------+

                     FIX Client
                         |
                         | TCP / FIX 4.4
                         v
              +----------------------+
              |    Java Backend      |
              |      QuickFIX/J      |
              +----------+-----------+
                         |
                         v
              +----------------------+
              |   OrderApplication   |
              +----------+-----------+
                         |
                         v
              +----------------------+
              |      OrderBook       |
              |   Matching Engine    |
              +----------+-----------+
                         |
             +-----------+-----------+
             |           |           |
             v           v           v
          MySQL        Kafka      WebSocket
             |           |           |
             |           |           v
             |           |      React/Vite
             |           |       Dashboard
             |           |
             |           v
             |       LTP Stream
             |
             v
       Persistent Data
```

## Features

**Trading**
- FIX 4.4 order entry
- QuickFIX/J session management
- TCP-based order communication
- In-memory order book
- Buy/Sell order matching
- Limit order support
- Partial fills
- Full fills
- Order status management
- Execution generation

**Persistence**
- MySQL integration
- Order persistence
- Execution persistence
- Security master
- Customer master
- Order audit trail
- Asynchronous persistence worker

**Market Data**
- Apache Kafka integration
- LTP publishing
- Symbol-based Kafka messages
- JSON market-data events
- Downstream consumer support

**Real-Time Dashboard**
- React/Vite frontend
- WebSocket communication
- Live order updates
- Live trade updates
- Order statistics
- Order filtering
- Trade information
- Audit information
- Connection status

**Testing**
- Python FIX client
- Functional order testing
- Multiple order generation
- Stress testing
- Resilience testing

## Technology Stack

| Technology | Purpose |
|---|---|
| Java 17+ | Trading engine |
| Maven | Java build system |
| QuickFIX/J | FIX 4.4 protocol |
| MySQL 8 | Database |
| JDBC | Database connectivity |
| Apache Kafka | LTP event streaming |
| Java-WebSocket | WebSocket server |
| React | Dashboard |
| Vite | Frontend development |
| JavaScript | Frontend logic |
| Python | Test client |
| simplefix | FIX message generation |
| Git/GitHub | Version control |


## System Components

### 1. AppLauncher

`AppLauncher.java` is the main entry point of the Java trading engine.

It initializes:

- WebSocket server
- Database persistence worker
- Kafka producer
- QuickFIX/J session
- FIX acceptor


### 2. OrderApplication

`OrderApplication.java` handles FIX application-level processing.

It coordinates:

- FIX messages
- Orders
- OrderBook
- Executions
- Persistence
- WebSocket updates
- Kafka LTP publishing

### 3. Order

The `Order` class represents an order inside the trading engine.

An order contains information such as:

- Order ID
- Client Order ID
- Symbol
- Side
- Price
- Quantity
- Original Quantity
- Status
- Timestamp

Example:

```text
Order ID:       123456789
Client Order:   10000001
Symbol:         AAPL
Side:           BUY
Price:          100
Quantity:       100
Status:         NEW
```

### 4. OrderBook

The `OrderBook` is the core matching component.

Conceptually, the order book contains two sides:

```text
BUY SIDE                    SELL SIDE

Price   Quantity            Price   Quantity
-----   --------            -----   --------
100.00     100              101.00      50
99.50      200              102.00     100
99.00      100              105.00     200
```

When a new order arrives, the engine checks the opposite side.

For example:

```text
BUY AAPL 100 @ 100
```

can match:

```text
SELL AAPL 100 @ 100
```

which results in an execution.

### 5. Execution

When two compatible orders match, the engine generates an `Execution`.

An execution contains:

- Execution ID
- Buy Order ID
- Sell Order ID
- Symbol
- Side
- Execution Quantity
- Execution Price
- Match Timestamp

Example:

```text
Execution ID:       12345
Buy Order ID:       10001
Sell Order ID:      10002
Symbol:             AAPL
Quantity:           100
Price:              100
```

## FIX 4.4 Order Entry

The trading engine communicates using the FIX 4.4 protocol.

The FIX server listens on:

```text
localhost:9876
```

The configuration is located at:

```text
lab2/src/main/resources/order-service.cfg
```

### FIX Session

Before sending orders, the client establishes a FIX session.

The client sends a Logon message:

```text
35=A
```

The test client uses:

```text
98=0
108=30
141=Y
```

### New Order Single

Actual orders are sent using:

```text
35=D
```

Important fields:

| Tag | Meaning | Example |
|---|---|---|
| 11 | Client Order ID | 10000001 |
| 21 | HandlInst | 1 |
| 55 | Symbol | AAPL |
| 54 | Side | 1 |
| 60 | Transaction Time | timestamp |
| 40 | Order Type | 2 |
| 44 | Price | 100 |
| 38 | Order Quantity | 100 |

Side:

```text
1 = BUY
2 = SELL
```

Order type:

```text
2 = LIMIT
```

## Order Processing Flow

The complete processing path is:

```text
Python FIX Client
       |
       | TCP
       v
localhost:9876
       |
       v
QuickFIX/J
       |
       v
OrderApplication
       |
       v
Order object
       |
       v
OrderBook
       |
       v
Matching Engine
       |
       +--------------------+
       |                    |
       | Match              | No Match
       v                    v
Execution              Resting Order
       |
       +----------+---------+
       |          |         |
       v          v         v
     MySQL      Kafka    WebSocket
       |          |         |
       v          v         v
 Persistence    LTP      Dashboard
```

## Order Book and Matching Engine

The engine distinguishes between orders that can be immediately executed and orders that must remain in the order book.

For example:

```text
BUY AAPL 100 @ 100
```

If there is no compatible SELL order:

```text
Order
  |
  v
OrderBook
  |
  v
Resting BUY Order
```

If there is:

```text
SELL AAPL 100 @ 100
```

then:

```text
BUY
 +
SELL
 |
 v
MATCH
 |
 v
EXECUTION
```

### Partial Matching

Orders may have different quantities.

Example:

```text
BUY  AAPL 100 @ 100
SELL AAPL 40  @ 100
```

The engine can execute:

```text
40 shares
```

and leave:

```text
BUY AAPL 60 @ 100
```

The BUY order is therefore partially filled.

## Order Lifecycle

A simplified order lifecycle is:

```text
        NEW
         |
         | Match
         v
PARTIALLY_FILLED
         |
         | Remaining quantity matched
         v
       FILLED
```

The system also maintains order status updates and audit events.

## Database

The MySQL database is:

```text
trading_system
```

The schema is located at:

```text
lab2/schema.sql
```

The database is used for persistent storage.

The Java application communicates with MySQL using JDBC.

## Database Tables

The schema contains the following major tables.

### security_master

Stores security/reference data.

Example securities:

```text
GOOG
MSFT
IBM
AAPL
AMZN
```

Fields include:

- symbol
- security_type
- description
- underlying
- lot_size

### customer_master

Stores customer reference information.

Fields include:

- customer_code
- customer_name
- customer_type
- credit_limit

### orders

Stores submitted orders.

Important fields:

- order_id
- cl_ord_id
- symbol
- side
- price
- quantity
- original_quantity
- status
- timestamp_micros

### executions

Stores completed trades.

Fields include:

- exec_id
- buy_order_id
- sell_order_id
- symbol
- side
- exec_qty
- exec_price
- match_time_micros

The execution table references the corresponding orders.

### order_audit_trail

Stores order lifecycle events.

Fields:

- event_id
- order_id
- event_type
- from_status
- to_status
- detail
- timestamp_micros

Audit events can later be retrieved for a particular order.

## Asynchronous Persistence

The backend uses a `BlockingQueue` for persistence.

```text
                 OrderApplication
                       |
                       v
              BlockingQueue<Object>
                       |
                       v
                 OrderPersister
                       |
                       v
                DatabaseManager
                       |
                       v
                     MySQL
```

The `OrderPersister` runs as a background worker.

This keeps database persistence separate from the main order-processing flow.

The engine can therefore place objects into the queue while the persistence worker handles database operations.

### DatabaseManager

`DatabaseManager.java` is responsible for database operations.

It provides functionality for:

- Inserting orders
- Updating orders
- Inserting executions
- Inserting audit events
- Loading audit trails

Example execution persistence:

```sql
INSERT INTO executions
(exec_id, buy_order_id, sell_order_id, symbol, side,
 exec_qty, exec_price, match_time_micros)
VALUES (?, ?, ?, ?, ?, ?, ?, ?);
```

Audit retrieval:

```sql
SELECT event_id,
       order_id,
       event_type,
       from_status,
       to_status,
       detail,
       timestamp_micros
FROM order_audit_trail
WHERE order_id = ?
ORDER BY timestamp_micros ASC;
```

## Kafka LTP Streaming

Kafka is used for publishing Last Traded Price information.

The Kafka broker runs on:

```text
localhost:9092
```

The Java application uses:

```text
LtpKafkaProducer.java
```

The topic is:

```text
ltp-updates
```

### LTP Message

After an execution, the producer can send a JSON event:

```json
{
  "symbol": "AAPL",
  "ltp": 100.000000,
  "timestampMicros": 123456789
}
```

The symbol is used as the Kafka record key.

Conceptually:

```text
Execution
    |
    v
LtpKafkaProducer
    |
    v
Kafka
    |
    v
ltp-updates
    |
    v
Downstream Consumers
```

### Why Kafka?

Kafka decouples the trading engine from downstream market-data consumers.

Instead of the trading engine directly communicating with every consumer:

```text
Trading Engine
    |
    +--> Pricing Service
    |
    +--> Market Data Service
    |
    +--> Analytics Service
```

Kafka allows:

```text
                 Trading Engine
                       |
                       v
                     Kafka
                       |
          +------------+------------+
          |            |            |
          v            v            v
      Pricing      Market Data   Analytics
       Service       Service      Service
```

This makes the architecture easier to extend.

## WebSocket Communication

The Java backend starts a WebSocket server on:

```text
localhost:8081
```

The React frontend connects using:

```text
ws://localhost:8081
```

The frontend WebSocket logic is located at:

```text
cmt-frontend/src/hooks/useWebSocket.js
```

### Why WebSocket?

Trading information needs to appear on the dashboard in real time.

Instead of repeatedly polling:

```text
Browser -> "Any new orders?"
Browser -> "Any new orders?"
Browser -> "Any new orders?"
```

the server can push updates:

```text
Java Backend
     |
     | WebSocket
     v
React Dashboard
```

When an order or trade occurs, the browser can receive the update immediately.

## React Dashboard

The React frontend is located at:

```text
cmt-frontend/
```

The dashboard is built using:

- React
- Vite
- JavaScript
- CSS
- WebSocket

Important files:

- Dashboard.jsx
- Dashboard.css
- OrderGrid.jsx
- OrderGrid.css
- useWebSocket.js

### Dashboard Information

The dashboard displays real-time information such as:

- Orders
- Trades
- Filled orders
- Unfilled orders
- Cancelled orders
- Order status
- Symbol
- Side
- Price
- Quantity
- Connection status
- Audit information

### Dashboard Connection

The main dashboard connects to:

```js
useWebSocket('ws://localhost:8081')
```

The flow is:

```text
FIX Client
    |
    v
Java Trading Engine
    |
    v
OrderBroadcaster
    |
    v
WebSocket :8081
    |
    v
useWebSocket.js
    |
    v
React Dashboard
```

## Python Test Client

The repository contains Python FIX testing utilities:

```text
stress_test/
```

Important files include:

- test_order.py
- stress.py
- resilience.py
- client.cfg
- FIX44.xml

The Python client communicates with:

```text
127.0.0.1:9876
```

### Installing simplefix

Install the FIX library:

```bash
python -m pip install simplefix
```

Verify Python:

```bash
python --version
```

### Sending Test Orders

The functional test can be run using:

```bash
python .\stress_test\test_order.py
```

The test client:

1. Creates a TCP socket.
2. Connects to port 9876.
3. Sends FIX Logon.
4. Sends FIX New Order Single messages.
5. Waits for processing.
6. Sends Logout.
7. Closes the connection.

## Stress Testing

The project includes:

```text
stress_test/stress.py
```

The stress test generates a large number of FIX orders.

The configuration includes:

```python
HOST = "127.0.0.1"
PORT = 9876

TOTAL_ORDERS = 10000
ORDERS_PER_SEC = 1000
```

The script generates randomized:

- Symbols
- Buy/Sell sides
- Prices
- Client Order IDs

Example symbols:

```text
MSFT
IBM
GOOG
```

Example sides:

```text
1 = BUY
2 = SELL
```

The script sends:

```text
FIX Logon
      |
      v
10,000 Orders
      |
      v
FIX Logout
```

For normal development, the smaller functional test should be run before the stress test.

### Stress Test Flow

```text
Python Stress Test
       |
       v
TCP Socket :9876
       |
       v
QuickFIX/J
       |
       v
Java Trading Engine
       |
       v
OrderBook
       |
       +------> Matching
       |
       +------> Persistence
       |
       +------> Kafka
       |
       +------> WebSocket
                    |
                    v
                Dashboard
```

## Ports

| Port | Service |
|---|---|
| 3306 | MySQL |
| 5173 | React/Vite |
| 8081 | Java WebSocket |
| 9092 | Kafka |
| 9876 | FIX 4.4 |

## Prerequisites

Install the following before running the project:

- Java 17+
- Maven
- Node.js
- npm
- MySQL 8+
- Apache Kafka
- Python 3+
- Git

Verify Java:

```bash
java -version
```

Verify Maven:

```bash
mvn -version
```

Verify Node:

```bash
node --version
```

Verify npm:

```bash
npm --version
```

Verify MySQL:

```bash
mysql --version
```

Verify Python:

```bash
python --version
```

Verify Git:

```bash
git --version
```

## Installation

Clone the repository:

```bash
git clone https://github.com/IshaRanjan/Trading-engine.git
```

Enter the project:

```bash
cd Trading-engine
```

## Configuration

The backend reads its FIX session settings from:

```text
lab2/src/main/resources/order-service.cfg
```

Typical settings include:

| Key | Purpose | Example |
|---|---|---|
| `ConnectionType` | Acceptor or initiator | `acceptor` |
| `SocketAcceptPort` | Port the FIX server listens on | `9876` |
| `StartTime` / `EndTime` | Trading session window | `00:00:00` / `23:59:59` |
| `HeartBtInt` | Heartbeat interval (seconds) | `30` |
| `FileStorePath` | QuickFIX/J message store location | `store/` |
| `FileLogPath` | QuickFIX/J log location | `log/` |

Database credentials, Kafka broker address, and WebSocket port are currently set directly in the source (`DatabaseManager.java`, `LtpKafkaProducer.java`, `AppLauncher.java`). For local development this is fine; for anything beyond that, move these into environment variables. A minimal `.env` might look like:

```env
DB_URL=jdbc:mysql://localhost:3306/trading_system
DB_USER=root
DB_PASSWORD=your_password_here
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
WEBSOCKET_PORT=8081
FIX_PORT=9876
```

Never commit a real `.env` file — see [Security](#security) below.

## Database Setup

Navigate to:

```bash
cd lab2
```

The database schema is:

```text
schema.sql
```

The schema creates:

```text
trading_system
```

and the following tables:

- security_master
- customer_master
- orders
- executions
- order_audit_trail

Run the SQL script through MySQL.

On Windows PowerShell, input redirection using `<` is not supported in the same way as Command Prompt.

You can instead execute:

```powershell
Get-Content .\schema.sql | mysql -u root -p
```

After entering the MySQL password, verify:

```sql
SHOW DATABASES;
```

Then:

```sql
USE trading_system;
SHOW TABLES;
```

## Kafka Setup

Kafka uses KRaft mode in this project.

Generate a cluster UUID:

```powershell
.\bin\windows\kafka-storage.bat random-uuid
```

Format storage:

```powershell
.\bin\windows\kafka-storage.bat format `
    -t YOUR_CLUSTER_ID `
    -c .\config\kraft\server.properties
```

Start Kafka:

```powershell
.\bin\windows\kafka-server-start.bat `
    .\config\kraft\server.properties
```

Kafka should be available on:

```text
localhost:9092
```

### Create Kafka Topic

Create the LTP topic:

```powershell
.\bin\windows\kafka-topics.bat `
    --create `
    --topic ltp-updates `
    --bootstrap-server localhost:9092 `
    --partitions 1 `
    --replication-factor 1
```

Check topics:

```powershell
.\bin\windows\kafka-topics.bat `
    --list `
    --bootstrap-server localhost:9092
```

Expected:

```text
ltp-updates
```

## Running the Backend

Navigate to:

```bash
cd lab2
```

Compile:

```bash
mvn clean compile
```

Copy dependencies:

```bash
mvn dependency:copy-dependencies
```

Run:

```bash
java -cp "target\classes;target\dependency\*" com.lab2.AppLauncher
```

The application starts:

```text
WebSocket Server -> 8081
FIX Server       -> 9876
Kafka            -> localhost:9092
MySQL            -> localhost:3306
```

## Running the Frontend

Open another PowerShell.

Navigate to:

```bash
cd cmt-frontend
```

Install dependencies:

```bash
npm install
```

Start the development server:

```bash
npm run dev
```

Open:

```text
http://localhost:5173
```

## Running the Test Client

Open another PowerShell.

From the project root:

```bash
python .\stress_test\test_order.py
```

The Python client connects to:

```text
127.0.0.1:9876
```

and sends FIX orders.

The orders should then become visible on the React dashboard.

## Complete Local Workflow

The complete system can be run using four terminals.

### Terminal 1 - Kafka

```powershell
cd D:\Tools\kafka_2.13-3.6.1

.\bin\windows\kafka-server-start.bat `
    .\config\kraft\server.properties
```

### Terminal 2 - Java Backend

```powershell
cd D:\Projects\Cmt_lab-main\lab2

mvn clean compile

mvn dependency:copy-dependencies

java -cp "target\classes;target\dependency\*" com.lab2.AppLauncher
```

### Terminal 3 - React

```powershell
cd D:\Projects\Cmt_lab-main\cmt-frontend

npm install

npm run dev
```

Open:

```text
http://localhost:5173
```

### Terminal 4 - Python FIX Client

```powershell
cd D:\Projects\Cmt_lab-main

python .\stress_test\test_order.py
```

## Example Order

A FIX New Order Single contains:

```text
35=D
11=10000001
21=1
55=AAPL
54=1
40=2
44=100
38=100
```

This represents approximately:

```text
BUY
Symbol: AAPL
Quantity: 100
Price: $100
Order Type: LIMIT
```

## Example Matching

Suppose the order book contains:

```text
SELL AAPL
Quantity: 100
Price: $100
```

Then a client sends:

```text
BUY AAPL
Quantity: 100
Price: $100
```

The matching engine finds:

```text
BUY  AAPL 100 @ 100
SELL AAPL 100 @ 100
```

and generates:

```text
EXECUTION
Symbol:   AAPL
Quantity: 100
Price:    100
```

The resulting flow is:

```text
Execution
    |
    +----> Update Buy Order
    |
    +----> Update Sell Order
    |
    +----> Store Execution in MySQL
    |
    +----> Create Audit Event
    |
    +----> Publish LTP to Kafka
    |
    +----> Broadcast Trade to WebSocket
                     |
                     v
                React Dashboard
```

### Partial Fill Example

Suppose:

```text
BUY  AAPL 100 @ 100
```

and:

```text
SELL AAPL 40 @ 100
```

Only 40 shares can be matched.

Result:

```text
Execution:
Quantity = 40
Price    = 100
```

Remaining BUY:

```text
Quantity = 60
Status   = PARTIALLY_FILLED
```

The remaining quantity stays in the order book.

### Database Persistence Flow

```text
OrderApplication
       |
       v
BlockingQueue
       |
       v
OrderPersister
       |
       v
DatabaseManager
       |
       +----> orders
       |
       +----> executions
       |
       +----> order_audit_trail
       |
       v
     MySQL
```

### Audit Trail

The system records order lifecycle events in:

```text
order_audit_trail
```

An audit record contains:

- event_id
- order_id
- event_type
- from_status
- to_status
- detail
- timestamp_micros

Audit events can be retrieved for an individual order and displayed by the frontend.

### Real-Time Dashboard Flow

```text
Order received
      |
      v
Java Backend
      |
      v
OrderBroadcaster
      |
      v
WebSocket :8081
      |
      v
useWebSocket.js
      |
      v
Dashboard.jsx
      |
      v
React UI
```

This allows the dashboard to update without refreshing the page.

### Kafka Flow

```text
Trade Execution
       |
       v
LtpKafkaProducer
       |
       v
Kafka Broker
localhost:9092
       |
       v
ltp-updates
       |
       v
Downstream Consumers
```

## Design Decisions

**FIX 4.4**

FIX provides a standardized financial messaging protocol for order entry.

**QuickFIX/J**

QuickFIX/J handles FIX session management and message processing so that the application can focus on trading logic.

**In-Memory Order Book**

The active order book is maintained in memory to avoid requiring database access for every matching decision.

**MySQL**

MySQL provides durable storage for:

- Orders
- Executions
- Audit events
- Reference data

**Kafka**

Kafka provides asynchronous event streaming and allows downstream consumers to process LTP events independently.

**WebSocket**

WebSocket provides low-latency server-to-client communication for the real-time trading dashboard.

**React**

React provides the UI required to monitor orders and executions in real time.

### Performance Considerations

The architecture separates the main workloads:

```text
             Order Entry
                  |
                  v
              Matching
                  |
        +---------+---------+
        |         |         |
        v         v         v
   Persistence  Kafka   WebSocket
        |         |         |
        v         v         v
      MySQL    Market     React
               Data      Dashboard
```

The order book remains in memory.

Database persistence is handled asynchronously.

Kafka decouples downstream market-data processing.

WebSocket avoids repeated polling from the frontend.

## Testing Strategy

The project provides multiple levels of testing.

**Unit / Automated Tests**

Located under:

```text
lab2/src/test/
```

**Functional FIX Testing**

Located under:

```text
stress_test/test_order.py
```

Used to verify that the FIX order-entry flow works.

**Stress Testing**

Located under:

```text
stress_test/stress.py
```

Used to generate large numbers of FIX orders.

**Resilience Testing**

Located under:

```text
stress_test/resilience.py
```

Used to test behavior under failure or unstable conditions.

## Known Limitations

- Only limit orders are currently supported — no market, stop, or stop-limit orders.
- No authentication or authorization on the FIX session or the dashboard.
- Database and Kafka connection details are hardcoded in source rather than externalized via environment variables.
- The order book is in-memory only; a backend restart clears all resting orders (no recovery/replay on startup).
- No pre-trade risk checks (e.g., credit limit or position limit enforcement), despite `credit_limit` existing in `customer_master`.
- Single-instance design — no clustering, load balancing, or high availability.
- No dedicated market-data microservice yet (see `MARKET_DATA_MICROSERVICE_SPEC.md` for the planned design).

## Future Improvements

Possible future improvements include:

- Market orders
- Stop orders
- Advanced order types
- Risk management
- Pre-trade validation
- Authentication
- Authorization
- User management
- Better configuration management
- Secret management
- Distributed Kafka consumers
- Dedicated market-data microservice
- Metrics (Prometheus, Grafana)
- Docker deployment
- Cloud deployment
- High availability
- Persistent order-book recovery
- Improved failure recovery
- Advanced matching algorithms
- More extensive automated testing
- Performance benchmarking


### End-to-End Summary

```text
                    PYTHON FIX CLIENT
                           |
                           |
                       FIX 4.4
                           |
                           v
                    +-------------+
                    | QuickFIX/J  |
                    +------+------+
                           |
                           v
                    +-------------+
                    |    Java     |
                    |   Engine    |
                    +------+------+
                           |
                           v
                    +-------------+
                    |  OrderBook  |
                    +------+------+
                           |
                           v
                      MATCHING
                           |
                +----------+----------+
                |          |          |
                v          v          v
             MySQL       Kafka    WebSocket
                |          |          |
                v          v          v
            Database      LTP      React UI
             Storage     Events    Dashboard
```

## Repository

GitHub:

```text
https://github.com/IshaRanjan/Trading-engine
```

## Author

**Isha Ranjan**

B.Tech. Computer Science and Financial Technology

GitHub:

```text
https://github.com/IshaRanjan
```
