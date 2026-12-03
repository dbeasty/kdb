package dev.kdb.cli

public object KdbCli {
    public fun run(args: Array<String>): Int {
        val (config, command) =
            try {
                parseArgs(args)
            } catch (e: IllegalArgumentException) {
                printUsage()
                System.err.println("Error: ${e.message}")
                return 2
            }
        if (command == null) {
            printUsage()
            return 2
        }
        return CliCommands.execute(config, command)
    }
}

public fun main(args: Array<String>) {
    kotlin.system.exitProcess(KdbCli.run(args))
}

private fun printUsage() {
    System.err.println(
        """
        kdb — KDB command-line interface (v1)

        Usage:
          kdb [--data-dir DIR] [--quiet] [--document-value-max-kb N] <command> ...

        Commands:
          init <namespace>
          put <namespace> <file|json>   stored byte-exact; a top-level "id" (UUID or any
                                        other non-empty string) is the document identity
          get <namespace> <docId>
          query <namespace> <sql>
          log <namespace>
          status <namespace>
          sync <namespace> <peer-uri>
          attach put <namespace> <docId> <name> <path> [mime]
          attach get <namespace> <docId> <name> <out-path>
          attach list <namespace> <docId>   one line per attachment: name, hash, size
          shell <namespace>          interactive REPL (put, query, get, …)
          unlock                     remove stale .kdb.lock after a crash

        File attachments (see kdb-spec-layer1-component3b-file-attachments.md):
          file put <namespace> [--id UUID] [--zip] <local-path>
          file put <namespace> --bundle <UUID> [--zip] <paths...>
          file get <namespace> --id <UUID> [-o path]
          file get <namespace> --bundle <UUID> [-o archive.zip]
          file get <namespace> --bundle <UUID> --member <fileId> [-o path]
          file meta <namespace> --id <UUID> | --bundle <UUID>
        """.trimIndent(),
    )
}
