export type LogLevel = "DEBUG" | "INFO" | "WARN" | "ERROR" | "CRITICAL";

export const LOG_LEVEL_RANK: Record<LogLevel, number> = {
  DEBUG: 0,
  INFO: 1,
  WARN: 2,
  ERROR: 3,
  CRITICAL: 4,
};

export interface LogEntry {
  id: string;
  timestamp: string;
  level: LogLevel;
  service: string;
  message: string;
  meta?: Record<string, unknown>;
}

export function formatLog(e: LogEntry): string {
  const meta = e.meta ? " " + JSON.stringify(e.meta) : "";
  return `[${e.timestamp}] ${e.level.padEnd(8)} ${e.service.padEnd(14)} ${e.message}${meta}`;
}
