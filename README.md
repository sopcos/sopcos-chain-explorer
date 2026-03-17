> ⚠️ **IMPORTANT NOTICE: LEGACY & EDUCATIONAL REPOSITORY** ⚠️
>
> This repository contains the original **Sopcos Chain Explorer** - the web-based block explorer and wallet prototype developed for the early Proof-of-Stake (PoS) version of the Sopcos ecosystem (`sopcos-chain`).
>
> As our architectural vision evolved towards **Industry 5.0**, traditional Web3 tools (like public block explorers and web wallets) were replaced by specialized industrial dashboards, deterministic liability views, and real-time event brokers (e.g., Sopcos Pulse) built on top of the zero-trust **Core Ledger**.
>
> This `sopcos-chain-explorer` repository is now marked as **Legacy**. It is being open-sourced alongside the main `sopcos-chain` repository purely as an **Educational Laboratory**. It serves as a practical reference for students, researchers, and developers who want to learn how to build a real-time blockchain explorer and web wallet interface from scratch in Go.
>
> *Note: The current, production-grade Sopcos Enterprise Stack (`core-ledger`, `axon`, `synapse`, `vinci`) remains closed-source and private to ensure maximum security for our industrial partners.*

---

# Sopcos Chain Explorer (Legacy)

A lightweight, fast, and real-time blockchain explorer and web wallet designed specifically for the legacy Sopcos PoS network. Built entirely in Go, it interfaces directly with a Sopcos Node via REST APIs and WebSockets.

## 🚀 Features

This explorer connects to a local or remote `sopcos-chain` node and provides the following capabilities:

- **Real-Time Dashboard:** Live updates of the latest blocks, network status, and current block height powered by WebSockets.
- **Block Details:** Deep dive into block hash, parent hash, validator identity, timestamp, and a comprehensive list of transactions within any specific block.
- **Transaction Details:** Forensic view of individual transactions including sender, receiver, amount, fee, transaction type, and execution status.
- **Account Details:** Check account balances, public keys, and full historical transaction logs for any given address.
- **Integrated Web Wallet:** A built-in interface to generate new cryptographic key pairs, register accounts on the network, check account IDs, and securely sign and broadcast transactions (e.g., Send SOPC) directly to the node.

## 🛠️ Prerequisites

- [Go](https://golang.org/dl/) (version 1.22 or higher)
- A running instance of the legacy [Sopcos Chain](https://github.com/sopcos/sopcos-chain) node.

## 🏁 Getting Started

1. **Navigate to the project directory:**
   ```bash
   cd sopcos-chain-explorer


2. **Create the configuration file:**
   Create a file named `config.yaml` in the root directory. Add your local or remote node configuration.
   *(Note: `config.yaml` is excluded from git to protect your API keys).*
   ```yaml
   server:
     port: ":8091"
   
   node:
     url: "http://localhost:8080" # Replace with your Sopcos Node URL
     api_key: "your_node_api_key_here"
   ```

3. **Install dependencies:**
   ```bash
   go mod tidy
   ```

4. **Run the Explorer:**
   ```bash
   go run cmd/main.go
   ```

5. **Access the Web Interface:**
   Open your web browser and navigate to http://localhost:8091.