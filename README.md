# CMT Trading Engine

## Real-Time FIX 4.4 Electronic Trading and Matching Engine

A real-time electronic trading engine implemented in Java using FIX 4.4 and QuickFIX/J, with an in-memory order book and matching engine, asynchronous MySQL persistence, Kafka-based Last Traded Price (LTP) streaming, WebSocket-based real-time updates, and a React/Vite trading dashboard.

The project provides a complete local simulation of an electronic trading workflow:

**FIX Client → FIX Acceptor → Trading Engine → Order Book → Matching → Persistence / Market Data / Dashboard**

---

# Table of Contents

- [Overview](#overview)
- [Key Features](#key-features)
- [System Architecture](#system-architecture)
- [End-to-End Order Flow](#end-to-end-order-flow)
- [Technology Stack](#technology-stack)
- [Project Structure](#project-structure)
- [Core Components](#core-components)
- [FIX 4.4 Integration](#fix-44-integration)
- [Order Processing](#order-processing)
- [Order Book and Matching Engine](#order-book-and-matching-engine)
- [Order Lifecycle](#order-lifecycle)
- [Database Architecture](#database-architecture)
- [Asynchronous Persistence](#asynchronous-persistence)
- [Kafka LTP Streaming](#kafka-ltp-streaming)
- [WebSocket Real-Time Updates](#websocket-real-time-updates)
- [React Dashboard](#react-dashboard)
- [Testing](#testing)
- [Stress Testing](#stress-testing)
- [Local Environment](#local-environment)
- [Installation and Setup](#installation-and-setup)
- [Running the Complete System](#running-the-complete-system)
- [Sending Test Orders](#sending-test-orders)
- [Example Matching Scenario](#example-matching-scenario)
- [Important Ports](#important-ports)
- [Configuration](#configuration)
- [Database Schema](#database-schema)
- [Kafka Topic](#kafka-topic)
- [Troubleshooting](#troubleshooting)
- [Performance Considerations](#performance-considerations)
- [Design Decisions](#design-decisions)
- [Future Improvements](#future-improvements)
- [Interview Explanation](#interview-explanation)
- [Author](#author)

---

# Overview

The CMT Trading Engine is a local electronic trading system designed to demonstrate the major components involved in processing financial orders.

A client submits an order using the **FIX 4.4 protocol**.

The Java backend receives the FIX message through **QuickFIX/J**, converts the message into an internal order representation, and passes it to the trading engine.

The trading engine maintains an **in-memory order book** and checks whether the incoming order can be matched with an existing order.

When a match occurs, the engine creates an **execution**.

The resulting trading information is then distributed to multiple parts of the system:

- Orders and executions are persisted to MySQL.
- Order lifecycle events are recorded in the audit trail.
- Last Traded Price information is published to Kafka.
- Live order and trade information is pushed to the React dashboard using WebSocket.

This creates an end-to-end trading workflow:

```text
                         +----------------------+
                         |    FIX Client        |
                         | Python / External     |
                         +----------+-----------+
                                    |
                                    | FIX 4.4
                                    | TCP :9876
                                    v
                         +----------+-----------+
                         |     QuickFIX/J       |
                         |    FIX Acceptor      |
                         +----------+-----------+
                                    |
                                    v
                         +----------+-----------+
                         |  OrderApplication    |
                         |   Java Backend       |
                         +----------+-----------+
                                    |
                                    v
                         +----------+-----------+
                         |      OrderBook       |
                         | Matching Engine       |
                         +----------+-----------+
                                    |
                   +----------------+----------------+
                   |                |                |
                   v                v                v
             +-----+------+   +-----+------+   +-----+------+
             |   MySQL    |   |   Kafka    |   | WebSocket  |
             | Persistence|   | LTP Stream |   | Live Feed  |
             +------------+   +------------+   +-----+------+
                                                     |
                                                     v
                                              +------+------+
                                              |    React    |
                                              |  Dashboard  |
                                              +-------------+
