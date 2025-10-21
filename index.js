const ChangeStreamProcessor = require("./ChangeStreamProcessor");
const { HealthMonitor, metrics } = require("./healt");

const processor = new ChangeStreamProcessor();

const healthMonitor = new HealthMonitor(processor);

// ===== EVENT LISTENERS COMPLETOS =====

// Eventos de conexión
processor.on("redisConnected", () => {
  console.log("✅ Redis connected successfully");
});

processor.on("redisDisconnected", () => {
  console.log("❌ Redis disconnected");
});

processor.on("redisError", (error) => {
  console.error("❌ Redis error:", error);
});

processor.on("mongoConnected", () => {
  console.log("✅ MongoDB connected successfully");
});

processor.on("mongoDisconnected", () => {
  console.log("❌ MongoDB disconnected");
});

processor.on("mongoConnectionError", (error) => {
  console.error("❌ MongoDB connection error:", error);
});

// Eventos de liderazgo
processor.on("leadershipAcquired", () => {
  console.log("👑 This pod is now the leader");
  metrics.increment("leadership.acquired");
});

processor.on("leadershipLost", async () => {
  console.log("⚠️ Leadership lost, attempting to regain...");
  metrics.increment("leadership.lost");
  await processor.tryBecomeLeader();
});

processor.on("leadershipError", (error) => {
  console.error("❌ Leadership error:", error);
});

processor.on("standbyMode", () => {
  console.log("🔄 Entering standby mode - waiting for leadership");
});

// Eventos de change stream
processor.on("changeStreamInitialized", () => {
  console.log("✅ Change stream initialized");
});

processor.on("changeStreamInitializationStarted", () => {
  console.log("🔄 Starting change stream initialization");
});

processor.on("streamError", (error) => {
  console.error("❌ Stream error:", error);
  metrics.increment("stream.errors");
});

processor.on("streamClosed", () => {
  console.log("🔌 Change stream closed");
});

processor.on("streamEnded", () => {
  console.log("🏁 Change stream ended");
});

// Eventos de procesamiento de cambios
processor.on("changeReceived", (change) => {
  console.log(
    "📥 Change received:",
    change.operationType,
    change.documentKey._id
  );
  metrics.increment("changes.received");
});

processor.on("changeProcessed", (change, result) => {
  console.log(
    "✅ Change processed:",
    change.operationType,
    change.documentKey._id
  );
  metrics.increment("changes.processed");

  if (result && result.processed) {
    metrics.increment(`changes.${change.operationType}.processed`);
  }
});

processor.on("changeError", (error, change) => {
  console.error(
    "❌ Change processing error:",
    error,
    "for change:",
    change.documentKey._id
  );
  metrics.increment("changes.errors");
});

processor.on("changeProcessingStarted", (change) => {
  console.log("🔄 Processing started for:", change.documentKey._id);
});

processor.on("changeProcessingCompleted", (change) => {
  console.log("✅ Processing completed for:", change.documentKey._id);
});

processor.on("changeLockAcquired", (change) => {
  console.log("🔒 Lock acquired for:", change.documentKey._id);
});

processor.on("changeAlreadyProcessing", (change) => {
  console.log("⏳ Change already being processed:", change.documentKey._id);
  metrics.increment("changes.skipped");
});

// Eventos de resume token
processor.on("resumeTokenFound", (token) => {
  console.log("🔍 Resume token found");
});

processor.on("resumeTokenNotFound", () => {
  console.log("🔍 No resume token found, starting from beginning");
});

processor.on("resumeTokenSaved", (token) => {
  console.log("💾 Resume token saved");
});

processor.on("resumeTokenError", (error) => {
  console.error("❌ Resume token error:", error);
});

processor.on("resumeTokenValidated", (isValid) => {
  console.log(
    isValid ? "✅ Resume token validated" : "❌ Resume token invalid"
  );
});

// Eventos de operaciones de negocio
processor.on("businessLogicStarted", (change) => {
  console.log("🔄 Business logic started for:", change.documentKey._id);
});

processor.on("businessLogicCompleted", (change) => {
  console.log("✅ Business logic completed for:", change.documentKey._id);
});

processor.on("businessLogicError", (error, change) => {
  console.error(
    "❌ Business logic error:",
    error,
    "for:",
    change.documentKey._id
  );
});

// Eventos de operaciones específicas
processor.on("insertOperationStarted", (change) => {
  console.log("🔄 Insert operation started:", change.documentKey._id);
});

processor.on("insertOperationCompleted", (change) => {
  console.log("✅ Insert operation completed:", change.documentKey._id);
});

processor.on("updateOperationStarted", (change) => {
  console.log("🔄 Update operation started:", change.documentKey._id);
});

processor.on("updateOperationCompleted", (change) => {
  console.log("✅ Update operation completed:", change.documentKey._id);
});

processor.on("deleteOperationStarted", (change) => {
  console.log("🔄 Delete operation started:", change.documentKey._id);
});

processor.on("deleteOperationCompleted", (change) => {
  console.log("✅ Delete operation completed:", change.documentKey._id);
});

processor.on("unhandledOperationType", (operationType, change) => {
  console.log(
    "❓ Unhandled operation type:",
    operationType,
    "for:",
    change.documentKey._id
  );
  metrics.increment("changes.unhandled");
});

// Eventos de estado general
processor.on("starting", () => {
  console.log("🚀 Processor starting...");
});

processor.on("started", () => {
  console.log("✅ Processor started successfully");
});

processor.on("startError", (error) => {
  console.error("❌ Processor failed to start:", error);
});

processor.on("stopping", () => {
  console.log("🛑 Processor stopping...");
});

processor.on("stopped", () => {
  console.log("✅ Processor stopped successfully");
});

processor.on("alreadyRunning", () => {
  console.log("ℹ️ Processor is already running");
});

processor.on("alreadyStopped", () => {
  console.log("ℹ️ Processor is already stopped");
});

processor.on("heartbeatStopped", () => {
  console.log("💔 Heartbeat stopped");
});

processor.on("heartbeatSuccess", () => {
  console.log("💓 Heartbeat successful");
});

processor.on("heartbeatError", (error) => {
  console.error("❌ Heartbeat error:", error);
});

// Evento genérico de error
processor.on("error", (error) => {
  console.error("❌ Processor error:", error);
  metrics.increment("processor.errors");
});

// ===== MANEJO DE SHUTDOWN =====

process.on("SIGTERM", async () => {
  console.log("📩 SIGTERM received, shutting down gracefully...");
  metrics.increment("shutdown.sigterm");
  await gracefulShutdown();
});

process.on("SIGINT", async () => {
  console.log("📩 SIGINT received, shutting down...");
  metrics.increment("shutdown.sigint");
  await gracefulShutdown();
});

process.on("uncaughtException", async (error) => {
  console.error("💥 Uncaught exception:", error);
  metrics.increment("shutdown.uncaughtException");
  await gracefulShutdown();
});

process.on("unhandledRejection", async (reason, promise) => {
  console.error("💥 Unhandled rejection at:", promise, "reason:", reason);
  metrics.increment("shutdown.unhandledRejection");
  await gracefulShutdown();
});

async function gracefulShutdown() {
  try {
    console.log("🛑 Starting graceful shutdown...");
    await processor.stop();
    console.log("✅ Graceful shutdown completed");
    process.exit(0);
  } catch (error) {
    console.error("❌ Error during shutdown:", error);
    process.exit(1);
  }
}

// ===== INICIAR EL PROCESADOR =====

console.log("🚀 Starting Change Stream Processor...");

processor
  .start()
  .then(() => {
    // Iniciar el monitoreo después de que el processor esté listo
    healthMonitor.startMonitoring();
  })
  .catch((error) => {
    console.error("❌ Failed to start processor:", error);
    process.exit(1);
  });

// ===== MONITOREO DE ESTADO =====

// Función para monitorear el estado periódicamente (complementario al HealthMonitor)
setInterval(() => {
  const status = processor.getStatus();
  console.log("📊 Quick Status:", {
    running: status.isRunning,
    leader: status.isLeader,
    redis: status.redisConnected ? "connected" : "disconnected",
    mongo: status.mongoConnected ? "connected" : "disconnected",
    stream: status.changeStreamOpen ? "open" : "closed",
  });
}, 30000); // Cada 30 segundos

// Exportar para acceso externo si es necesario
module.exports = { processor, healthMonitor, metrics };
