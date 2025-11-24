package mongo

import (
	"context"
	"errors"
	"fmt"
	"time"

	sink "github.com/streamingfast/substreams-sink"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

var ErrCursorNotFound = errors.New("cursor not found")

type cursorDocument struct {
	Id       string `bson:"id"`
	Cursor   string `bson:"cursor"`
	BlockNum uint64 `bson:"block_num"`
	BlockID  string `bson:"block_id"`
}

func (l *Loader) GetCursor(ctx context.Context, outputModuleHash string) (*sink.Cursor, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	// DEBUG: Print what we're searching for
	fmt.Printf("DEBUG GetCursor: Searching for cursor with outputModuleHash=%q\n", outputModuleHash)

	res := l.database.Collection("_cursors").FindOne(
		ctx,
		bson.M{"id": outputModuleHash},
	)

	if res.Err() != nil {
		if res.Err() == mongo.ErrNoDocuments {
			fmt.Printf("DEBUG GetCursor: No document found with id=%q (returning ErrCursorNotFound)\n", outputModuleHash)
			return nil, ErrCursorNotFound
		}
		fmt.Printf("DEBUG GetCursor: Database error: %v\n", res.Err())
		return nil, fmt.Errorf("getting cursor %q:  %w", outputModuleHash, res.Err())
	}

	var c cursorDocument
	if err := res.Decode(&c); err != nil {
		return nil, fmt.Errorf("decoding cursor %q:  %w", outputModuleHash, err)
	}

	// DEBUG: Print what we found in the database
	fmt.Printf("DEBUG GetCursor: Found document - Id=%s, Cursor=%q (len=%d), BlockNum=%d, BlockID=%s\n",
		c.Id, c.Cursor, len(c.Cursor), c.BlockNum, c.BlockID)

	cursor, err := sink.NewCursor(c.Cursor)
	if err != nil {
		fmt.Printf("DEBUG GetCursor: sink.NewCursor() returned error: %v\n", err)
		return nil, fmt.Errorf("creating cursor from string: %w", err)
	}

	// DEBUG: Check if the cursor is blank after creation
	fmt.Printf("DEBUG GetCursor: Created cursor - IsBlank=%v, Block=%v\n",
		cursor.IsBlank(), cursor.Block())

	return cursor, nil
}

func (l *Loader) WriteCursor(ctx context.Context, moduleHash string, c *sink.Cursor) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	// DEBUG: Print what we're about to save
	fmt.Printf("DEBUG WriteCursor: Saving cursor - moduleHash=%s, Cursor=%q (len=%d), BlockNum=%d, BlockID=%s, IsBlank=%v\n",
		moduleHash, c.String(), len(c.String()), c.Block().Num(), c.Block().ID(), c.IsBlank())

	filter := bson.M{"id": moduleHash}
	update := bson.M{"$set": cursorDocument{Id: moduleHash, Cursor: c.String(), BlockNum: c.Block().Num(), BlockID: c.Block().ID()}}

	res, err := l.database.Collection("_cursors").UpdateOne(ctx, filter, update, options.Update().SetUpsert(true))
	if err != nil {
		return fmt.Errorf("updating cursor %q:  %w", moduleHash, err)
	}

	if res.UpsertedCount > 0 || res.ModifiedCount > 0 || res.MatchedCount > 0 {
		return nil
	}

	// else we need to insert it

	_, err = l.database.Collection("_cursors").InsertOne(ctx, cursorDocument{Id: moduleHash, Cursor: c.String(), BlockNum: c.Block().Num(), BlockID: c.Block().ID()})
	if err != nil {
		return fmt.Errorf("inserting cursor %q:  %w", moduleHash, err)
	}

	return nil
}
