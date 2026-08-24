# CMT Trading Engine

A real-time electronic trading engine built around the FIX 4.4 protocol, with an in-memory order book, order matching, MySQL persistence, Kafka-based LTP streaming, WebSocket updates, and a React monitoring dashboard.

## Overview

The CMT Trading Engine simulates the core workflow of an electronic trading system:

```text
FIX Client
    |
    | FIX 4.4
    v
QuickFIX/J Acceptor
    |
    v
Java Trading Engine
    |
    v
Order Book & Matching Engine
    |
    +------------------> MySQL
    |                     |
    |                     +--> Orders
    |                     +--> Executions
    |                     +--> Audit Trail
    |
    +------------------> Kafka
    |                     |
    |                     +--> LTP Updates
    |
    +------------------> WebSocket
                          |
                          v
                   React Dashboard
