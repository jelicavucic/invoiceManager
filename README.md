# invoiceManager

## Project Overview

InvoiceManager is a distributed application designed for automated invoice processing. The system consists of independent Java services that communicate through network protocols, with each service responsible for a specific stage of invoice processing.

This project was developed as part of the Network and Distributed Programming course at the Faculty of Electrical Engineering, University of Banja Luka.

## Key Features

- Automatic detection and processing of XML invoices
- Data integrity verification using SHA-256
- Invoice validation and duplicate detection
- Automatic currency conversion using an external REST API
- Automatic and manual invoice approval
- Retry mechanism for failed operations
- Real-time invoice monitoring
- REST API for accessing invoices and statistics

## System Architecture

The invoice processing pipeline consists of six independent services:

- **Watcher Service** – Detects and forwards incoming invoices.
- **Parser Service** – Parses XML and verifies data integrity.
- **Validator Service** – Validates invoice data.
- **Enrichment Service** – Retrieves exchange rates and performs currency conversion.
- **Approval Service** – Manages invoice approval and rejection.
- **Aggregator Service** – Stores processing results and distributes real-time notifications.

## Technologies Used

- Java
- Redis
- Message Queuing (MQ)
- TCP Sockets
- Java RMI
- UDP Multicast
- REST API
- XML and JSON
- Maven

## Author

**Jelica Vučić**

Faculty of Electrical Engineering

University of Banja Luka

Network and Distributed Programming — Academic Year 2025/2026

---

Developed as an academic project focused on distributed systems, network communication, and automated data processing.
