```mermaid
graph TD
    subgraph Client["Client"]
        Args["Command line"]
        Stdin["stdin"]
        Stdout["stdout"]
        Encode["Encode"]
        ProduceLoop["Produce loop"]
        ReplyFifo["Reply FIFO"]
        SubFifo["Subscriber FIFO"]
        Consume["Consume"]
        HBc["Heartbeat goroutine (every 1 s)"]
    end

    subgraph Protocol["Protocol"]
        Create["Create"]
        Check["Check"]
        Prod["Produce"]
        Sub["Subscribe"]
        Commit["Commit"]
        HB["Heartbeat"]
        Disconnect["Disconnect"]
        List["List"]
        Info["Info"]
    end

    subgraph Server["Server"]
        HT["HashTable (clients)"]
        Topic["Topic (one goroutine per topic)"]
        PF["Prefix Filter"]
        Deliver["Deliver (one goroutine per consumer)"]
        Watch["watchClients"]
    end

    Args -->|"arguments"| Encode
    Encode -->|"sends a request on the server FIFO"| Protocol
    Stdin -->|"key:value lines or raw records"| ProduceLoop
    ProduceLoop -->|"one request per message"| Prod

    ReplyFifo -->|"WaitReply prints the reply"| Stdout
    SubFifo -->|"reads messages"| Consume
    Consume -->|"prints each message"| Stdout
    Consume -->|"commits the offset after each message"| Commit
    Consume -->|"starts"| HBc
    HBc -->|"sends a heartbeat"| HB
    Consume -->|"on Ctrl+C"| Disconnect

    Create -->|"creates the topic and its goroutine"| Topic
    Check -->|"looks up the topic"| Topic
    Prod -->|"queues the message"| Topic

    Sub -->|"inserts or updates the client"| HT
    Sub -->|"registers the consumer"| Topic
    Topic -->|"inserts consumer name and prefix"| PF
    Topic -->|"starts"| Deliver

    Commit -->|"updates the client offset"| HT
    Commit -->|"wakes up if messages are pending"| Deliver

    HB -->|"updates LastSeen"| HT
    Watch -->|"reads LastSeen"| HT
    Watch -->|"drops clients silent for 3 s"| Topic

    Disconnect -->|"marks the client as disconnected"| HT
    Disconnect -->|"removes the consumer"| Topic
    Topic -->|"removes consumer from"| PF

    Deliver -->|"reads stored messages"| Topic
    Deliver -->|"matches the prefix"| PF
    Deliver -->|"writes on the client FIFO"| SubFifo
    Deliver -->|"broken pipe: drops the client"| Topic

    List -->|"reads the topic list"| Topic
    Info -->|"reads client metadata"| HT

    Topic -.->|"reply: topic list, OK or topic not found"| ReplyFifo
    HT -.->|"reply: info JSON"| ReplyFifo
```