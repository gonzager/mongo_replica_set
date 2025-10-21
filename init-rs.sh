#!/bin/bash
echo "Waiting for MongoDB to be fully ready..."
sleep 10

echo "Initializing replica set..."
mongosh --host mongo --port 27017 -u admin -p 1234 --authenticationDatabase admin <<EOF
try {
  const status = rs.status();
  print("Replica set already initialized:", status.set);
} catch (err) {
  if (err.codeName === "NotYetInitialized" || /not yet initialized/.test(err.message)) {
    print("Initializing new replica set...");
    rs.initiate({
      _id: "rs0",
      members: [{ _id: 0, host: "mongo:27017",  priority: 1} ]
    });
  } else {
    print("Error checking replica set:", tojson(err));
    quit(1);
  }
}
EOF

echo "Waiting for replica set to become primary..."
sleep 5

echo "Verifying replica set status..."
mongosh --host mongo --port 27017 -u admin -p 1234 --authenticationDatabase admin --eval '
  const status = rs.status();
  print("Replica set status:", status.ok);
  const primary = status.members.find(m => m.state === 1);
  print("Primary:", primary ? primary.name : "No primary");
'a

echo "Replica set setup completed successfully!"
