# Java NIO Multi-Room Chat

A terminal chat application built with non-blocking Java NIO sockets. The server handles multiple clients through a single selector loop and supports chat rooms, nicknames, room creation, room switching, and basic protocol messages.

## Quick path

1. Start the server:

   ```bash
   mvn compile exec:java -Dexec.mainClass=ServidorChatNIO
   ```

2. Start one or more clients in separate terminals:

   ```bash
   mvn compile exec:java -Dexec.mainClass=ClienteChat
   ```

3. Use commands such as `/salas`, `/usuarios`, `/crear <room>`, `/unirse <room>`, and `/salir`.

## What this demonstrates

| Area | Implementation |
|------|----------------|
| Networking | `ServerSocketChannel`, `SocketChannel`, `Selector` |
| Concurrency model | Non-blocking event loop instead of one thread per client |
| Protocol | Line-based commands: login, messages, room list, user list, quit |
| State management | Server-side maps for clients, rooms, and pending writes |

## Limitations

- No authentication or encryption.
- The default server port is hardcoded to `5000`.
- This is an academic networking project, not a production chat service.

## Portfolio note

This project is included because it shows event-driven network programming, protocol design, and multi-client state management in plain Java.
