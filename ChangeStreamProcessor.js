const { MongoClient, ObjectId, Timestamp } = require("mongodb");
const Redis = require("ioredis");
const { EventEmitter } = require("events");
const os = require("os");

class ChangeStreamProcessor extends EventEmitter {
  constructor(options = {}) {
    super();

    this.config = {
      mongoUri:
        process.env.MONGODB_URI ||
        "mongodb://admin:1234@localhost:27017/?replicaSet=rs0&authSource=admin&directConnection=true",
      redisUri: process.env.REDIS_URL || "redis://localhost:6379",
      redisPassword: process.env.REDIS_PASSWORD || "1qaz!QAZ",
      collectionName: "outbox",
      lockTimeout: 60000,
      heartbeatInterval: 10000,
      heartbeatJitter: 1000, // nuevo: jitter configurable
      resumeTokenKey: "changeStream:resumeToken",
      leaderLockKey: "changeStream:leader:lock",
      processedEventsKey: "changeStream:processed:",
      maxConnectionAttempts: 5,
      connectionRetryDelay: 5000,
      ...options,
    };

    this.redis = null;
    this.mongoClient = null;
    this.changeStream = null;
    this.heartbeatTimer = null;

    this.isLeader = false;
    this.isRunning = false;
  }

  /* ------------------- Conexión a Redis ------------------- */
  async initializeRedis() {
    this.redis = new Redis(this.config.redisUri, {
      password: this.config.redisPassword,
      retryStrategy: (times) => Math.min(times * 1000, 10000),
      maxRetriesPerRequest: 3,
    });

    this.redis.on("error", (err) => {
      console.error("Redis error:", err);
      this.emit("redisError", err);
    });
    this.redis.on("connect", () => {
      console.log("Redis connected");
      this.emit("redisConnected");
    });
    this.redis.on("close", () => {
      console.log("Redis connection closed");
      this.emit("redisDisconnected");
    });

    await this.redis.ping();
  }

  /* ------------------- Conexión a MongoDB ------------------- */
  async initializeMongo() {
    this.mongoClient = new MongoClient(this.config.mongoUri, {
      useNewUrlParser: true,
      useUnifiedTopology: true,
      retryWrites: true,
      w: "majority",
      retryReads: true,
      serverSelectionTimeoutMS: 5000,
      connectTimeoutMS: 10000,
    });

    await this.mongoClient.connect();
    await this.mongoClient.db().admin().ping();
    console.log("MongoDB connected");
    this.emit("mongoConnected");
  }

  /* ------------------- Liderazgo ------------------- */
  getProcessIdentifier() {
    return `${process.pid}-${os.hostname()}`;
  }

  async acquireLeadership() {
    try {
      const result = await this.redis.set(
        this.config.leaderLockKey,
        this.getProcessIdentifier(),
        "NX",
        "PX",
        this.config.lockTimeout
      );
      return result === "OK";
    } catch (err) {
      console.error("Error acquiring leadership:", err);
      this.emit("leadershipError", err);
      return false;
    }
  }

  async renewLeadership() {
    try {
      const currentLeader = await this.redis.get(this.config.leaderLockKey);
      if (currentLeader === this.getProcessIdentifier()) {
        const renewed = await this.redis.pexpire(
          this.config.leaderLockKey,
          this.config.lockTimeout
        );
        return renewed === 1;
      }
      return false;
    } catch (err) {
      console.error("Error renewing leadership:", err);
      this.emit("leadershipError", err);
      return false;
    }
  }

  async tryBecomeLeader() {
    const acquired = await this.acquireLeadership();
    if (acquired) {
      this.isLeader = true;
      this.emit("leadershipAcquired");
      await this.initializeChangeStream();
    } else {
      this.isLeader = false;
      this.emit("leadershipNotAcquired");
    }
  }

  startHeartbeat() {
    this.heartbeatTimer = setInterval(async () => {
      if (!this.isRunning) return;

      if (this.isLeader) {
        const stillLeader = await this.renewLeadership();
        if (!stillLeader) {
          console.log("Lost leadership");
          this.isLeader = false;
          await this.stopChangeStream();
          this.emit("leadershipLost");
        }
      } else {
        const jitter = Math.floor(Math.random() * this.config.heartbeatJitter);
        setTimeout(() => this.tryBecomeLeader(), jitter);
      }
    }, this.config.heartbeatInterval / 2);
  }

  /* ------------------- Change Stream ------------------- */
  async getResumeToken() {
    const data = await this.redis.get(this.config.resumeTokenKey);
    return data ? JSON.parse(data) : null;
  }

  async saveResumeToken(token) {
    if (!token || !token._data) return;
    await this.redis.set(this.config.resumeTokenKey, JSON.stringify(token));
    this.emit("resumeTokenSaved", token);
  }

  async initializeChangeStream() {
    try {
      const resumeToken = await this.getResumeToken();
      const options = {
        fullDocument: "updateLookup",
        batchSize: 1000,
        maxAwaitTimeMS: 1000,
      };
      if (resumeToken) {
        options.startAfter = resumeToken;
        this.emit("resumeFromToken", resumeToken);
      } else {
        options.startAtOperationTime = new Timestamp({
          t: Math.floor(Date.now() / 1000), // segundos desde Epoch
          i: 1, // incremento
        });
        this.emit("startFromCurrentTime");
      }

      const db = this.mongoClient.db("store");
      const collection = db.collection(this.config.collectionName);
      this.changeStream = collection.watch([], options);

      this.setupChangeStreamListeners();
    } catch (err) {
      console.error("Error initializing change stream:", err);
      this.emit("streamInitError", err);
    }
  }

  setupChangeStreamListeners() {
    this.changeStream.on("change", async (change) => {
      try {
        this.emit("changeReceived", change);
        await this.saveResumeToken(change._id);
        const result = await this.processChangeWithLock(change);
        this.emit("changeProcessed", change, result);
      } catch (err) {
        this.emit("changeError", err, change);
      }
    });

    this.changeStream.on("error", (err) => {
      console.error("Change stream error:", err);
      this.restartChangeStream();
    });

    this.changeStream.on("close", () => this.emit("streamClosed"));
    this.changeStream.on("end", () => this.emit("streamEnded"));
  }

  /* ------------------- Procesamiento ------------------- */
  async processChangeWithLock(change) {
    const changeId = change._id.toString();
    const eventKey = `${this.config.processedEventsKey}${changeId}`;

    try {
      const lock = await this.redis.set(
        eventKey,
        "processing",
        "NX",
        "PX",
        60000
      );
      if (lock !== "OK")
        return { processed: false, reason: "already_processing" };

      await this.processBusinessLogic(change);
      await this.redis.set(eventKey, "processed", "PX", 86400000);
      return { processed: true, changeId };
    } catch (err) {
      await this.redis.del(eventKey);
      throw err;
    }
  }

  async processBusinessLogic(change) {
    switch (change.operationType) {
      case "insert":
        return this.handleInsert(change);
      case "update":
        return this.handleUpdate(change);
      case "delete":
        return this.handleDelete(change);
      case "replace":
        return this.handleReplace(change);
      default:
        this.emit("unhandledOperationType", change.operationType, change);
    }
  }

  async handleInsert(change) {
    console.log("Insert:", change.documentKey._id);
  }
  async handleUpdate(change) {
    console.log("Update:", change.documentKey._id);
  }
  async handleDelete(change) {
    console.log("Delete:", change.documentKey._id);
  }
  async handleReplace(change) {
    console.log("Replace:", change.documentKey._id);
  }

  /* ------------------- Ciclo de vida ------------------- */
  async start() {
    if (this.isRunning) return;
    this.isRunning = true;

    await this.initializeRedis();
    await this.initializeMongo();
    await this.tryBecomeLeader();
    this.startHeartbeat();
  }

  async stopChangeStream() {
    if (this.changeStream) await this.changeStream.close();
    this.changeStream = null;
  }
  async stopMongo() {
    if (this.mongoClient) await this.mongoClient.close();
    this.mongoClient = null;
  }
  async stopRedis() {
    if (this.redis) await this.redis.quit();
    this.redis = null;
  }

  async stop() {
    this.isRunning = false;
    this.isLeader = false;
    clearInterval(this.heartbeatTimer);

    await this.stopChangeStream();
    await this.stopMongo();
    await this.stopRedis();
  }

  async restartChangeStream() {
    await this.stopChangeStream();
    await this.stopMongo();
    await new Promise((r) => setTimeout(r, 5000));
    await this.initializeMongo();
    await this.initializeChangeStream();
  }

  /* ------------------- Estado ------------------- */
  getStatus() {
    return {
      isRunning: this.isRunning,
      isLeader: this.isLeader,
      redisConnected: this.redis?.status === "ready",
      mongoConnected:
        this.mongoClient && !this.mongoClient.topology.isDestroyed(),
      changeStreamOpen: !!(this.changeStream && !this.changeStream.closed),
    };
  }
}

module.exports = ChangeStreamProcessor;
