package mongodb_test

import (
	"bytes"
	"context"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

func skipUpstreamBug(t *testing.T, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in mongodb/mongo-go-driver v2.11.0, not reported yet: " + symptom)
	}
}

type dialer func(ctx context.Context, network, addr string) (net.Conn, error)

func (d dialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return d(ctx, network, addr)
}

// run calls f with a server and a client that is connected to it.
func run(t *testing.T, opts *options.ClientOptions, f func(t *testing.T, vnet *wiretest.Net, server *mongod, client *mongo.Client)) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		server := startServer(vnet.MustListen("tcp", serverAddr))
		client, err := mongo.Connect(opts.ApplyURI("mongodb://" + serverAddr + "/?replicaSet=rs").
			SetDialer(dialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
				return vnet.DialFromContext(ctx, network, "10.0.0.1:0", addr)
			})))
		require.NoError(t, err)
		defer client.Disconnect(context.Background())
		require.NoError(t, client.Ping(t.Context(), nil))
		f(t, vnet, server, client)
	})
}

// testReconnect breaks every connection once and uses the client again a
// minute later.
func testReconnect(t *testing.T, connectTimeout time.Duration) {
	run(t, options.Client().SetConnectTimeout(connectTimeout), func(t *testing.T, _ *wiretest.Net, server *mongod, client *mongo.Client) {
		time.Sleep(time.Minute)
		server.disconnect()
		_ = client.Ping(t.Context(), nil) // finds the broken connection
		time.Sleep(time.Minute)
		assert.NoError(t, client.Ping(t.Context(), nil), "the server has been reachable for a minute")
	})
}

func TestReconnect(t *testing.T) {
	testReconnect(t, 30*time.Second)
}

// The documentation of ClientOptions.SetConnectTimeout says: "If set to 0, no
// timeout will be used." With 0, the second heartbeat calls a nil cancel
// function. The panic is recovered, and it ends the goroutine that monitors the
// server. After the next network error the server stays unknown, and every
// operation fails until the application makes a new Client.
func TestReconnectWithoutConnectTimeout(t *testing.T) {
	skipUpstreamBug(t, "with ConnectTimeout 0 the client never recovers from a broken connection")
	testReconnect(t, 0)
}

// testDisconnect disconnects a client with a deadline of five seconds, while
// the server is silent and a new connection waits for its handshake.
func testDisconnect(t *testing.T, connectTimeout time.Duration) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		server := startServer(vnet.MustListen("tcp", serverAddr))
		silence := make(chan struct{})
		server.before = func(string, bson.Raw) error {
			<-silence
			return errDropReply
		}
		client, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + serverAddr + "/?replicaSet=rs").
			SetConnectTimeout(connectTimeout).
			SetMinPoolSize(1).
			SetDialer(dialer(vnet.DialContext)))
		require.NoError(t, err)
		time.Sleep(time.Second)

		done := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			done <- client.Disconnect(ctx)
		}()
		select {
		case <-done:
			close(silence)
		case <-time.After(time.Hour):
			t.Error("Disconnect with a timeout of 5s still runs after an hour")
			close(silence)
			<-done
		}
	})
}

func TestDisconnectSilentServer(t *testing.T) {
	testDisconnect(t, 30*time.Second)
}

// The documentation of Client.Disconnect says: "If the context expires via
// cancellation, deadline, or timeout before the in use connections have
// returned, the in use connections will be closed". With ConnectTimeout 0,
// Disconnect first waits for every handshake in progress, without a limit. A
// comment in the pool says that it should not: "allow pool close to cancel
// connection establishment so shutdown doesn't block indefinitely if
// connectTimeout=0".
func TestDisconnectSilentServerWithoutConnectTimeout(t *testing.T) {
	skipUpstreamBug(t, "with ConnectTimeout 0, Disconnect outlives its context while a handshake hangs")
	testDisconnect(t, 0)
}

func insertModel(id any) mongo.ClientBulkWrite {
	doc := bson.D{{Key: "x", Value: 1}}
	if id != nil {
		doc = bson.D{{Key: "_id", Value: id}}
	}
	return mongo.ClientBulkWrite{Database: "db", Collection: "coll", Model: mongo.NewClientInsertOneModel().SetDocument(doc)}
}

// testBulkWriteInsertedID inserts a document without an _id. The server loses
// its first replies to bulkWrite after it carried out the command.
func testBulkWriteInsertedID(t *testing.T, lost int64) {
	run(t, options.Client(), func(t *testing.T, _ *wiretest.Net, server *mongod, client *mongo.Client) {
		var count atomic.Int64
		server.after = func(name string, _ bson.Raw) error {
			if name == "bulkWrite" && count.Add(1) <= lost {
				return errDropReply
			}
			return nil
		}
		result, err := client.BulkWrite(t.Context(), []mongo.ClientBulkWrite{insertModel(nil)},
			options.ClientBulkWrite().SetVerboseResults(true))
		require.NoError(t, err)
		docs := server.docs("db.coll")
		require.Len(t, docs, 1)
		assert.Equal(t, docs[0].Lookup("_id").ObjectID(), result.InsertResults[0].InsertedID)
	})
}

func TestClientBulkWriteInsertedID(t *testing.T) {
	testBulkWriteInsertedID(t, 0)
}

// The documentation of ClientBulkWriteInsertResult.InsertedID says: "The _id of
// the inserted document." The driver encodes the documents again for a retry
// and makes a new _id. The server recognizes the retry and does not insert
// again, so the result has an _id that is not in the database.
func TestClientBulkWriteInsertedIDAfterRetry(t *testing.T) {
	skipUpstreamBug(t, "after a retry, Client.BulkWrite returns an InsertedID that does not exist")
	testBulkWriteInsertedID(t, 1)
}

// testBulkWriteOrdered runs three inserts in two batches. The first one fails.
func testBulkWriteOrdered(t *testing.T, wc *writeconcern.WriteConcern) {
	run(t, options.Client(), func(t *testing.T, _ *wiretest.Net, server *mongod, client *mongo.Client) {
		server.maxWriteBatchSize = 2
		server.disconnect() // connections keep the limit of their handshake
		time.Sleep(time.Minute)

		_, err := client.Database("db").Collection("coll").InsertOne(t.Context(), bson.D{{Key: "_id", Value: 1}})
		require.NoError(t, err)
		_, err = client.BulkWrite(t.Context(), []mongo.ClientBulkWrite{insertModel(1), insertModel(2), insertModel(3)},
			options.ClientBulkWrite().SetOrdered(true).SetWriteConcern(wc))
		require.Error(t, err)
		assert.Len(t, server.docs("db.coll"), 1, "documents after the first write failed")
	})
}

func TestClientBulkWriteOrdered(t *testing.T) {
	testBulkWriteOrdered(t, writeconcern.W1())
}

// The documentation of ClientBulkWriteOptions.SetOrdered says: "If true, no
// writes will be executed after one fails." When the reply to a batch also has
// a write concern error, the driver goes on with the next batch.
func TestClientBulkWriteOrderedWriteConcernError(t *testing.T) {
	skipUpstreamBug(t, "an ordered Client.BulkWrite goes on after a failed write if there is a write concern error too")
	testBulkWriteOrdered(t, &writeconcern.WriteConcern{W: 2})
}

// testMatchedCount upserts one document, which matches nothing, and then
// inserts one.
func testMatchedCount(t *testing.T, id int, wantErr bool) {
	run(t, options.Client(), func(t *testing.T, _ *wiretest.Net, _ *mongod, client *mongo.Client) {
		coll := client.Database("db").Collection("coll")
		_, err := coll.InsertOne(t.Context(), bson.D{{Key: "_id", Value: 1}})
		require.NoError(t, err)
		result, err := coll.BulkWrite(t.Context(), []mongo.WriteModel{
			mongo.NewUpdateOneModel().SetFilter(bson.D{{Key: "x", Value: 1}}).SetUpdate(bson.D{{Key: "$set", Value: bson.D{{Key: "y", Value: 1}}}}).SetUpsert(true),
			mongo.NewInsertOneModel().SetDocument(bson.D{{Key: "_id", Value: id}}),
		})
		require.Equal(t, wantErr, err != nil)
		assert.EqualValues(t, 1, result.UpsertedCount)
		assert.EqualValues(t, 0, result.MatchedCount)
	})
}

func TestBulkWriteMatchedCount(t *testing.T) {
	testMatchedCount(t, 2, false)
}

// The documentation of BulkWriteResult.MatchedCount says: "The number of
// documents matched by filters in update and replace operations." The server
// counts upserts too, and the driver subtracts them, but not when an ordered
// bulk write stops at an error.
func TestBulkWriteMatchedCountAfterError(t *testing.T) {
	skipUpstreamBug(t, "MatchedCount of an ordered BulkWrite that fails includes the upserted documents")
	testMatchedCount(t, 1, true)
}

// testGridFSClose uploads a small file. The server breaks the connection at the
// first inserts into the files collection, and Close is called until it returns
// no error.
func testGridFSClose(t *testing.T, failures int64) {
	run(t, options.Client(), func(t *testing.T, _ *wiretest.Net, server *mongod, client *mongo.Client) {
		var count atomic.Int64
		server.before = func(name string, cmd bson.Raw) error {
			if name == "insert" && cmd.Lookup("insert").StringValue() == "fs.files" && count.Add(1) <= failures {
				return errDropReply
			}
			return nil
		}
		bucket := client.Database("db").GridFSBucket()
		upload, err := bucket.OpenUploadStream(t.Context(), "file")
		require.NoError(t, err)
		_, err = upload.Write([]byte("content"))
		require.NoError(t, err)
		if err = upload.Close(); err != nil {
			time.Sleep(time.Minute)
			err = upload.Close()
		}
		require.NoError(t, err)

		var got bytes.Buffer
		_, err = bucket.DownloadToStream(t.Context(), upload.FileID, &got)
		require.NoError(t, err, "download of a file that was uploaded without an error")
		assert.Equal(t, "content", got.String())
	})
}

// The driver retries one failure by itself.
func TestGridFSCloseAfterOneFailure(t *testing.T) {
	testGridFSClose(t, 1)
}

// The documentation of GridFSUploadStream.Close says: "Close writes file
// metadata to the files collection and cleans up any resources associated with
// the UploadStream." After an error, a second Close uploads 16 MiB of the unused
// buffer as more chunks and returns no error, but the file cannot be read.
//
// The same happens after an error in Write, which counts the chunks before they
// are stored: Close then returns no error and leaves a file with missing chunks.
func TestGridFSCloseAfterTwoFailures(t *testing.T) {
	skipUpstreamBug(t, "a GridFS upload that is closed again after an error reports success and leaves a file that cannot be read")
	testGridFSClose(t, 2)
}

// testWithTransaction runs a transaction with a timeout of three seconds.
func testWithTransaction(t *testing.T, outage bool) {
	run(t, options.Client(), func(t *testing.T, vnet *wiretest.Net, server *mongod, client *mongo.Client) {
		session, err := client.StartSession()
		require.NoError(t, err)
		defer session.EndSession(context.Background())
		if outage {
			server.disconnect()
			time.Sleep(time.Millisecond)
			vnet.Isolate(&net.IPAddr{IP: net.ParseIP("10.0.1.1")})
		}

		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		start := time.Now()
		_, err = session.WithTransaction(ctx, func(ctx context.Context) (any, error) {
			return client.Database("db").Collection("coll").InsertOne(ctx, bson.D{{Key: "x", Value: 1}})
		})
		assert.Equal(t, outage, err != nil)
		// Aborting ignores the context, as documented, and may wait another 30s
		// for a server.
		assert.Less(t, time.Since(start), 40*time.Second)
	})
}

func TestWithTransaction(t *testing.T) {
	testWithTransaction(t, false)
}

// The documentation of WithTransaction says that context deadlines and
// cancellations are not respected while it aborts the transaction. It does not
// say so for the retries. When no server can be reached, it calls the callback
// again and again for two minutes after its context has ended.
func TestWithTransactionOutage(t *testing.T) {
	skipUpstreamBug(t, "WithTransaction goes on for two minutes after its context has ended when no server can be reached")
	testWithTransaction(t, true)
}
