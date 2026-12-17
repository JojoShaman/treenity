package protocol

const Usage = `Usage:
  ./client <ipc_identifier> <command> [arguments]

Commands:
  create <topic_name>                 create a new topic
  list                                list all topics
  produce <topic_name> [--raw]        send messages read from stdin
  subscribe <topic_name> <name>       receive messages from a topic
      [--prefix <prefix>]               only keys starting with <prefix>
      [--offset <offset>]               start at a given offset
      [--raw]                           binary output
  info <subscriber_name>              show a subscriber's metadata

Example:
  ./client /tmp/treenity.server.1234 create user_events`
