const { MongoClient } = require("mongodb");

const uri =
  "mongodb://admin:1234@localhost:27017/?replicaSet=rs0&authSource=admin&directConnection=true";

async function run() {
  const client = new MongoClient(uri);
  await client.connect();

  const db = client.db("store");
  const fns = db.collection("fns");
  const outbox = db.collection("outbox");

  // let changeStream;
  // let resumeToken;

  // const startChangeStream = async () => {
  //   try {
  //     const pipeline = [{ $match: { operationType: "insert" } }];

  //     changeStream = outbox.watch(pipeline, {
  //       fullDocument: "updateLookup",
  //       resumeAfter: resumeToken, // Reanudar desde el último token
  //     });

  //     changeStream.on("change", async (change) => {
  //       console.log(">> Nuevo evento en OUTBOX:");
  //       console.log(JSON.stringify(change.fullDocument, null, 2));

  //       // Guardar el token para posibles reconexiones
  //       resumeToken = change._id;

  //       const id = change.fullDocument._id;

  //       // Marcar como procesado
  //       await outbox.updateOne(
  //         { _id: id },
  //         { $set: { processed: true, processedAt: new Date() } }
  //       );

  //       console.log(`Documento ${id} procesado`);
  //     });

  //     changeStream.on("error", (error) => {
  //       console.error("Error en change stream:", error);
  //       // Reconectar después de un error
  //       setTimeout(() => {
  //         console.log("Reconectando change stream...");
  //         changeStream.close();
  //         startChangeStream();
  //       }, 1000);
  //     });

  //     console.log("Change stream iniciado");
  //   } catch (error) {
  //     console.error("Error al iniciar change stream:", error);
  //     setTimeout(startChangeStream, 1000);
  //   }
  // };

  // // Iniciar el change stream
  // await startChangeStream();

  // Función para insertar datos de prueba
  const insertTestData = async () => {
    const session = client.startSession();
    let result = {};
    try {
      await session.withTransaction(async () => {
        const fnDoc = {
          name: "fx",
          value: Math.random() * 10, // Valor diferente cada vez
          fn: "x => x**2",
        };
        await fns.insertOne(fnDoc, { session });

        result = await outbox.insertOne(
          {
            event: "FN_CREATED",
            payload: fnDoc,
            createdAt: new Date(),
            processed: false,
          },
          { session }
        );
      });
      console.log(
        "Transacción OK: fns insertado y outbox registrado. ID: " +
          result.insertedId
      );
    } catch (err) {
      console.error("Error en transacción:", err);
    }
  };

  // Insertar datos cada 5 segundos para testing
  setInterval(insertTestData, 10000);

  // Manejar cierre graceful
  process.on("SIGINT", async () => {
    console.log("Cerrando conexiones...");
    if (changeStream) changeStream.close();
    await client.close();
    process.exit(0);
  });
}

run().catch(console.error);
