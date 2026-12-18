/* PolyBench MongoDB healthcheck (run by mongosh; see healthcheck.sh).
 *
 *  - Fresh volume: mongod starts with replication.replSetName set but no replica-set
 *    config. This script initiates a single-member set that advertises
 *    PB_MONGO_RS_HOST (the compose service DNS name). The step is idempotent.
 *  - Exit 0 only while this node is the writable PRIMARY of its configured set.
 *    Multi-document ACID transactions need a replica-set primary, so "healthy"
 *    means "transactions work", not just "process is up".
 *
 * During the official entrypoint's initdb phase the temporary mongod runs without a
 * replSet and before the root user exists. The connection or the hello check then
 * fails, the script exits 1, and Docker retries.
 */
'use strict';

const advertisedHost = process.env.PB_MONGO_RS_HOST || 'mongo:27017';
let healthy = false;

try {
  const hello = db.adminCommand({ hello: 1 });

  if (hello.setName && hello.isWritablePrimary) {
    healthy = true;
  } else if (hello.isreplicaset && !hello.setName) {
    // replSet configured on the command line / config file but never initiated.
    const opts = db.adminCommand({ getCmdLineOpts: 1 });
    const setName = opts.parsed.replication && opts.parsed.replication.replSetName;
    if (!setName) {
      throw new Error('mongod reports isreplicaset but has no replication.replSetName');
    }
    db.adminCommand({
      replSetInitiate: { _id: setName, members: [{ _id: 0, host: advertisedHost }] },
    });
    print(`polybench: initiated replica set '${setName}' with member ${advertisedHost}`);
  } else {
    print(`polybench: waiting (setName=${hello.setName}, writablePrimary=${hello.isWritablePrimary})`);
  }
} catch (err) {
  // AlreadyInitialized just means a previous probe won the race; the next probe will pass.
  print(`polybench: not ready: ${err.message}`);
}

quit(healthy ? 0 : 1);
