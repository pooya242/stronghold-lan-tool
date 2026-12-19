# Stronghold LAN Tool

Go client/server that lets friends play an old RTS over a virtual LAN via a WebSocket relay.

## Features
- Go server and client
- WebSocket relay / WireGuard-based networking

## Tech stack
Go, WebSockets

## Setup
```bash
pip install -r requirements.txt   # if present
cp .env.example .env              # then fill in your own values
```

> All credentials, user data and session files are intentionally excluded. Configure everything through environment variables.
