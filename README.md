# Crear keyfile para autenticación del replica set

openssl rand -base64 756 > mongo-keyfile
chmod 444 mongo-keyfile

## La intension de toda esta configuracion es agregar el RS

    rs.initiate({
      _id: "rs0",
      members: [{ _id: 0, host: "mongo:27017" }],
    });
