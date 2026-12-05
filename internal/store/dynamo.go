package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// Dynamo is the DynamoDB-backed Store. It speaks the DynamoDB JSON API
// directly (standard library only, signed with AWS SigV4).
//
// All signup writes go to the primary region (design §9); point Endpoint /
// Region at it. Availability checks may read a local replica.
type Dynamo struct {
	Endpoint      string // e.g. https://dynamodb.us-east-1.amazonaws.com or http://localhost:8000
	Region        string
	HandlesTable  string // partition key "pk"
	AccountsTable string // partition key "accountId"
	Creds         Credentials
	HTTP          *http.Client
}

// NewDynamoFromEnv builds a store using the standard AWS environment variables.
func NewDynamoFromEnv(endpoint, region, tablePrefix string) *Dynamo {
	if endpoint == "" {
		endpoint = "https://dynamodb." + region + ".amazonaws.com"
	}
	return &Dynamo{
		Endpoint:      strings.TrimSuffix(endpoint, "/"),
		Region:        region,
		HandlesTable:  tablePrefix + "handles",
		AccountsTable: tablePrefix + "accounts",
		Creds: Credentials{
			AccessKeyID:     os.Getenv("AWS_ACCESS_KEY_ID"),
			SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
			SessionToken:    os.Getenv("AWS_SESSION_TOKEN"),
		},
		HTTP: &http.Client{Timeout: 5 * time.Second},
	}
}

type av = map[string]any

func sv(v string) av { return av{"S": v} }
func nv(v int64) av  { return av{"N": strconv.FormatInt(v, 10)} }

type item = map[string]map[string]string

func getS(it item, k string) string { return it[k]["S"] }
func getN(it item, k string) int64 {
	v, _ := strconv.ParseInt(it[k]["N"], 10, 64)
	return v
}

// freeCondition: the key is unused, or it was released and its quarantine is over.
// (TTL deletion can lag by days, so we never rely on TTL for correctness.)
const freeCondition = "attribute_not_exists(#pk) OR (#st = :q AND #ra < :now)"

func (d *Dynamo) handlePut(key, accountID string, now int64) av {
	return av{"Put": av{
		"TableName": d.HandlesTable,
		"Item": av{
			"pk": sv(key), "accountId": sv(accountID), "st": sv(string(Active)), "normV": nv(1),
		},
		"ConditionExpression":      freeCondition,
		"ExpressionAttributeNames": av{"#pk": "pk", "#st": "st", "#ra": "releaseAt"},
		"ExpressionAttributeValues": av{
			":q": sv(string(Quarantined)), ":now": nv(now),
		},
	}}
}

func (d *Dynamo) CreateAccount(ctx context.Context, signupID string, a Account, now int64) error {
	err := d.call(ctx, "TransactWriteItems", av{
		// Same token within 10 minutes = same result, so client retries are safe.
		"ClientRequestToken": signupID,
		"TransactItems": []av{
			d.handlePut(a.UsernameKey, a.ID, now), // index 0
			d.handlePut(a.EmailKey, a.ID, now),    // index 1
			{"Put": av{ // index 2
				"TableName": d.AccountsTable,
				"Item": av{
					"accountId": sv(a.ID), "signupId": sv(a.SignupID), "username": sv(a.Username),
					"usernameKey": sv(a.UsernameKey), "email": sv(a.Email), "emailKey": sv(a.EmailKey),
					"createdAt": nv(a.CreatedAt),
				},
				"ConditionExpression":      "attribute_not_exists(#id)",
				"ExpressionAttributeNames": av{"#id": "accountId"},
			}},
		},
	}, nil)

	var ae *APIError
	if !errors.As(err, &ae) {
		return err
	}
	switch ae.Code {
	case "TransactionCanceledException":
		for _, r := range ae.Reasons {
			if r == "TransactionConflict" {
				return ErrConflict
			}
		}
		failed := func(i int) bool { return i < len(ae.Reasons) && ae.Reasons[i] == "ConditionalCheckFailed" }
		switch {
		case failed(0):
			return ErrUsernameTaken
		case failed(1):
			return ErrEmailTaken
		case failed(2):
			return ErrAccountExists
		}
	case "IdempotentParameterMismatchException":
		return ErrIdempotencyMismatch
	}
	return err
}

func (d *Dynamo) DeleteAccount(ctx context.Context, a Account, releaseAt int64) error {
	quarantine := func(key string) av {
		return av{"Update": av{
			"TableName":                d.HandlesTable,
			"Key":                      av{"pk": sv(key)},
			"UpdateExpression":         "SET #st = :q, #ra = :ra",
			"ConditionExpression":      "#acc = :acc AND #st = :active",
			"ExpressionAttributeNames": av{"#st": "st", "#ra": "releaseAt", "#acc": "accountId"},
			"ExpressionAttributeValues": av{
				":q": sv(string(Quarantined)), ":ra": nv(releaseAt),
				":acc": sv(a.ID), ":active": sv(string(Active)),
			},
		}}
	}
	err := d.call(ctx, "TransactWriteItems", av{
		"TransactItems": []av{
			{"Delete": av{
				"TableName":                d.AccountsTable,
				"Key":                      av{"accountId": sv(a.ID)},
				"ConditionExpression":      "attribute_exists(#id)",
				"ExpressionAttributeNames": av{"#id": "accountId"},
			}},
			quarantine(a.UsernameKey),
			quarantine(a.EmailKey),
		},
	}, nil)
	var ae *APIError
	if errors.As(err, &ae) && ae.Code == "TransactionCanceledException" {
		return ErrNotFound
	}
	return err
}

func (d *Dynamo) GetHandle(ctx context.Context, key string, consistent bool) (*Handle, error) {
	var out struct{ Item item }
	err := d.call(ctx, "GetItem", av{
		"TableName": d.HandlesTable, "Key": av{"pk": sv(key)}, "ConsistentRead": consistent,
	}, &out)
	if err != nil || out.Item == nil {
		return nil, err
	}
	return &Handle{
		Key:       getS(out.Item, "pk"),
		AccountID: getS(out.Item, "accountId"),
		Status:    Status(getS(out.Item, "st")),
		ReleaseAt: getN(out.Item, "releaseAt"),
		NormV:     int(getN(out.Item, "normV")),
	}, nil
}

func (d *Dynamo) GetAccount(ctx context.Context, id string) (*Account, error) {
	var out struct{ Item item }
	err := d.call(ctx, "GetItem", av{
		"TableName": d.AccountsTable, "Key": av{"accountId": sv(id)}, "ConsistentRead": true,
	}, &out)
	if err != nil || out.Item == nil {
		return nil, err
	}
	it := out.Item
	return &Account{
		ID: getS(it, "accountId"), SignupID: getS(it, "signupId"), Username: getS(it, "username"),
		UsernameKey: getS(it, "usernameKey"), Email: getS(it, "email"), EmailKey: getS(it, "emailKey"),
		CreatedAt: getN(it, "createdAt"),
	}, nil
}

func (d *Dynamo) ScanHandleKeys(ctx context.Context, fn func(string) error) error {
	var start any
	for {
		req := av{
			"TableName":                d.HandlesTable,
			"ProjectionExpression":     "#pk",
			"ExpressionAttributeNames": av{"#pk": "pk"},
		}
		if start != nil {
			req["ExclusiveStartKey"] = start
		}
		var out struct {
			Items            []item
			LastEvaluatedKey map[string]any
		}
		if err := d.call(ctx, "Scan", req, &out); err != nil {
			return err
		}
		for _, it := range out.Items {
			if err := fn(getS(it, "pk")); err != nil {
				return err
			}
		}
		if len(out.LastEvaluatedKey) == 0 {
			return nil
		}
		start = out.LastEvaluatedKey
	}
}

// CreateTables creates both tables (on-demand) if missing and enables TTL on
// handles.releaseAt. In production, infrastructure code creates them as a
// global table with replicas in the read regions.
func (d *Dynamo) CreateTables(ctx context.Context) error {
	for t, key := range map[string]string{d.HandlesTable: "pk", d.AccountsTable: "accountId"} {
		err := d.call(ctx, "CreateTable", av{
			"TableName":            t,
			"AttributeDefinitions": []av{{"AttributeName": key, "AttributeType": "S"}},
			"KeySchema":            []av{{"AttributeName": key, "KeyType": "HASH"}},
			"BillingMode":          "PAY_PER_REQUEST",
		}, nil)
		var ae *APIError
		if err != nil && !(errors.As(err, &ae) && ae.Code == "ResourceInUseException") {
			return err
		}
		for i := 0; ; i++ {
			var out struct{ Table struct{ TableStatus string } }
			if err := d.call(ctx, "DescribeTable", av{"TableName": t}, &out); err != nil {
				return err
			}
			if out.Table.TableStatus == "ACTIVE" {
				break
			}
			if i == 60 {
				return fmt.Errorf("table %s not ACTIVE after 60s", t)
			}
			time.Sleep(time.Second)
		}
	}
	err := d.call(ctx, "UpdateTimeToLive", av{
		"TableName":               d.HandlesTable,
		"TimeToLiveSpecification": av{"AttributeName": "releaseAt", "Enabled": true},
	}, nil)
	var ae *APIError
	if errors.As(err, &ae) && ae.Code == "ValidationException" && strings.Contains(ae.Message, "already enabled") {
		return nil
	}
	return err
}

// ---- transport ----

// APIError is an error returned by DynamoDB.
type APIError struct {
	Code, Message string
	Status        int
	Reasons       []string // TransactionCanceledException: one code per item
}

func (e *APIError) Error() string {
	return fmt.Sprintf("dynamodb: %s (%d): %s", e.Code, e.Status, e.Message)
}

func retryable(err error) bool {
	var ae *APIError
	if errors.As(err, &ae) {
		switch ae.Code {
		case "ThrottlingException", "ProvisionedThroughputExceededException",
			"RequestLimitExceeded", "TransactionInProgressException", "InternalServerError":
			return true
		}
		return ae.Status >= 500
	}
	return err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}

// call invokes one DynamoDB operation, retrying throttling, 5xx and network
// errors with exponential backoff and jitter. Retrying a signup transaction is
// safe because it carries a ClientRequestToken.
func (d *Dynamo) call(ctx context.Context, op string, in any, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	backoff := 25 * time.Millisecond
	for attempt := 0; ; attempt++ {
		err = d.once(ctx, op, body, out)
		if !retryable(err) || attempt == 4 {
			return err
		}
		sleep := backoff/2 + time.Duration(rand.Int63n(int64(backoff)))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(sleep):
		}
		backoff *= 2
	}
}

func (d *Dynamo) once(ctx context.Context, op string, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.Endpoint+"/", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810."+op)
	signV4(req, body, d.Creds, d.Region, "dynamodb", time.Now())

	resp, err := d.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		var e struct {
			Type     string `json:"__type"`
			Message  string `json:"message"`
			MessageU string `json:"Message"`
			Reasons  []struct {
				Code string `json:"Code"`
			} `json:"CancellationReasons"`
		}
		_ = json.Unmarshal(raw, &e)
		ae := &APIError{Code: e.Type, Message: e.Message, Status: resp.StatusCode}
		if i := strings.LastIndexByte(ae.Code, '#'); i >= 0 {
			ae.Code = ae.Code[i+1:]
		}
		if ae.Message == "" {
			ae.Message = e.MessageU
		}
		for _, r := range e.Reasons {
			ae.Reasons = append(ae.Reasons, r.Code)
		}
		return ae
	}
	if out != nil {
		return json.Unmarshal(raw, out)
	}
	return nil
}
