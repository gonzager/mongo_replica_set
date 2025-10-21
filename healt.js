// Sistema de métricas simple
const metrics = {
  counters: {},
  increment: function (name) {
    this.counters[name] = (this.counters[name] || 0) + 1;
    console.log(`📈 Metric ${name}: ${this.counters[name]}`);
  },
  get: function (name) {
    return this.counters[name] || 0;
  },
  getAll: function () {
    return { ...this.counters };
  },
};

class HealthMonitor {
  constructor(processor) {
    this.processor = processor;
    this.metrics = {
      startTime: Date.now(),
      eventsProcessed: 0,
      eventsByType: {},
      lastEventTime: null,
      errors: 0,
      errorsByType: {},
      leadershipChanges: 0,
      redisConnections: 0,
      mongoConnections: 0,
      streamRestarts: 0,
      heartbeats: 0,
    };

    this.hourlyStats = {
      events: 0,
      errors: 0,
      startTime: Date.now(),
    };
  }

  startMonitoring() {
    // Monitoreo cada minuto
    setInterval(() => this.logMetrics(), 60000);

    // Reset horario
    setInterval(() => this.resetHourlyStats(), 3600000);

    // Health check cada 30 segundos
    setInterval(() => this.healthCheck(), 30000);

    this.setupEventListeners();
  }

  setupEventListeners() {
    const p = this.processor;

    // Eventos de procesamiento
    p.on("changeProcessed", (change, result) => {
      this.metrics.eventsProcessed++;
      this.hourlyStats.events++;
      this.metrics.lastEventTime = new Date();

      const opType = change.operationType;
      this.metrics.eventsByType[opType] =
        (this.metrics.eventsByType[opType] || 0) + 1;

      metrics.increment("events.processed");
      metrics.increment(`events.${opType}`);
    });

    // Eventos de liderazgo
    p.on("leadershipAcquired", () => {
      this.metrics.leadershipChanges++;
      metrics.increment("leadership.acquired");
    });

    p.on("leadershipLost", () => {
      metrics.increment("leadership.lost");
    });

    // Eventos de conexión
    p.on("redisConnected", () => {
      this.metrics.redisConnections++;
      metrics.increment("redis.connections");
    });

    p.on("mongoConnected", () => {
      this.metrics.mongoConnections++;
      metrics.increment("mongo.connections");
    });

    // Eventos de error
    p.on("error", (error) => {
      this.handleError("processor", error);
    });

    p.on("changeError", (error, change) => {
      this.handleError(`change.${change.operationType}`, error);
    });

    p.on("redisError", (error) => {
      this.handleError("redis", error);
    });

    p.on("mongoConnectionError", (error) => {
      this.handleError("mongo", error);
    });

    p.on("businessLogicError", (error, change) => {
      this.handleError(`business.${change.operationType}`, error);
    });

    // Eventos del stream
    p.on("changeStreamRestarted", () => {
      this.metrics.streamRestarts++;
      metrics.increment("stream.restarts");
    });

    p.on("heartbeatSuccess", () => {
      this.metrics.heartbeats++;
      metrics.increment("heartbeats.success");
    });

    p.on("heartbeatError", (error) => {
      this.handleError("heartbeat", error);
    });
  }

  handleError(type, error) {
    this.metrics.errors++;
    this.hourlyStats.errors++;
    this.metrics.errorsByType[type] =
      (this.metrics.errorsByType[type] || 0) + 1;

    metrics.increment("errors.total");
    metrics.increment(`errors.${type}`);

    console.error(`[${type}] Error:`, error.message);
  }

  logMetrics() {
    const uptime = Date.now() - this.metrics.startTime;
    const status = this.processor.getStatus();

    const eventsPerMinute = this.calculateRate(
      this.metrics.eventsProcessed,
      uptime
    );
    const errorRate = this.calculateErrorRate();

    console.log(`
📊 === Change Stream Health Report ===
⏰ Uptime: ${this.formatDuration(uptime)}
🔄 Status: ${this.getStatusEmoji(status)}
👑 Leader: ${status.isLeader ? "✅ Yes" : "❌ No"}
🔴 Redis: ${status.redisConnected ? "✅ Connected" : "❌ Disconnected"}
🍃 MongoDB: ${status.mongoConnected ? "✅ Connected" : "❌ Disconnected"}
📡 Stream: ${status.changeStreamOpen ? "✅ Open" : "❌ Closed"}
---
📈 Events: ${this.metrics.eventsProcessed}
📅 Events/Min: ${eventsPerMinute.toFixed(2)}
⏱️  Last Event: ${this.formatTime(this.metrics.lastEventTime)}
❌ Errors: ${this.metrics.errors} (${errorRate}%)
🔄 Leadership Changes: ${this.metrics.leadershipChanges}
🔁 Stream Restarts: ${this.metrics.streamRestarts}
💓 Heartbeats: ${this.metrics.heartbeats}
---
🕐 Hourly Stats:
   📊 Events: ${this.hourlyStats.events}
   ❌ Errors: ${this.hourlyStats.errors}
=============================
    `);

    // Log detallado por tipo de evento
    if (Object.keys(this.metrics.eventsByType).length > 0) {
      console.log("📋 Events by type:", this.metrics.eventsByType);
    }

    if (Object.keys(this.metrics.errorsByType).length > 0) {
      console.log("📋 Errors by type:", this.metrics.errorsByType);
    }
  }

  healthCheck() {
    const status = this.processor.getStatus();

    if (!status.redisConnected) {
      console.warn("⚠️  Redis health check: Disconnected");
      metrics.increment("healthcheck.redis.failed");
    }

    if (!status.mongoConnected) {
      console.warn("⚠️  MongoDB health check: Disconnected");
      metrics.increment("healthcheck.mongo.failed");
    }

    if (status.isLeader && !status.changeStreamOpen) {
      console.warn("⚠️  Leader health check: Change stream closed");
      metrics.increment("healthcheck.stream.failed");
    }
  }

  resetHourlyStats() {
    console.log("🔄 Resetting hourly statistics");
    this.hourlyStats = {
      events: 0,
      errors: 0,
      startTime: Date.now(),
    };
  }

  calculateRate(count, timeMs) {
    const minutes = timeMs / 60000;
    return minutes > 0 ? count / minutes : 0;
  }

  calculateErrorRate() {
    return this.metrics.eventsProcessed > 0
      ? ((this.metrics.errors / this.metrics.eventsProcessed) * 100).toFixed(2)
      : "0.00";
  }

  formatDuration(ms) {
    const seconds = Math.floor(ms / 1000);
    const days = Math.floor(seconds / 86400);
    const hours = Math.floor((seconds % 86400) / 3600);
    const minutes = Math.floor((seconds % 3600) / 60);
    const secs = seconds % 60;

    return `${days}d ${hours}h ${minutes}m ${secs}s`;
  }

  formatTime(date) {
    return date ? date.toLocaleTimeString() : "Never";
  }

  getStatusEmoji(status) {
    if (!status.isRunning) return "🔴 Stopped";
    if (status.isLeader) return "✅ Leader";
    return "🟡 Standby";
  }

  getMetrics() {
    return {
      basic: { ...this.metrics },
      hourly: { ...this.hourlyStats },
      current: this.processor.getStatus(),
      global: metrics.getAll(),
    };
  }
}

module.exports = { HealthMonitor, metrics };
