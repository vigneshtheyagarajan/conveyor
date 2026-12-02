// Preload (node --import): print this process's peak memory (resident set) when it exits.
process.on("exit", () => process.stderr.write(`maxrss_mb=${(process.resourceUsage().maxRSS / 1024).toFixed(1)}\n`));
