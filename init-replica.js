try {
  const status = rs.status();
  if (status.ok === 0) {
    rs.initiate({
      _id: "rs0",
      members: [{ _id: 0, host: "localhost:27017" }],
    });
    print("Replica set iniciado");
  } else {
    print("Replica set ya inicializado, no se hace nada");
  }
} catch (e) {
  print("Replica set ya inicializado o error:", e);
}
