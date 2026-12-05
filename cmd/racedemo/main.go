// Command racedemo fires many simultaneous signups for the SAME username at a
// running server and shows that exactly one wins.
//
//	go run ./cmd/server -no-rate-limit
//	go run ./cmd/racedemo -n 300 -username speedy
//
// Each simulated user sends its own Idempotency-Key. If the OS drops a
// connection (common on Windows when hundreds arrive in the same millisecond),
// the request is retried with the SAME key, which is safe: a retry can never
// create a second account. This is exactly how a real client should retry.
package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"
)

func main() {
	url := flag.String("url", "http://localhost:8080", "server base URL")
	n := flag.Int("n", 200, "concurrent signups")
	username := flag.String("username", fmt.Sprintf("racer%d", time.Now().Unix()%100000), "username everyone wants")
	retries := flag.Int("retries", 3, "retries per request on network errors (same Idempotency-Key)")
	flag.Parse()

	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		results   = map[string]int{}
		winners   = map[string]bool{}
		netErrors = map[string]int{}
		retried   int
		start     = make(chan struct{})
	)
	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: *n, MaxConnsPerHost: 0},
	}
	for i := 0; i < *n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var b [12]byte
			rand.Read(b[:])
			key := "sg_" + hex.EncodeToString(b[:])
			body, _ := json.Marshal(map[string]string{
				"username": *username,
				"email":    fmt.Sprintf("%s_%d@example.com", key, i),
			})
			<-start // release everyone at the same instant

			var resp *http.Response
			var err error
			for attempt := 0; attempt <= *retries; attempt++ {
				if attempt > 0 {
					mu.Lock()
					retried++
					mu.Unlock()
					time.Sleep(time.Duration(attempt*50) * time.Millisecond)
				}
				req, _ := http.NewRequest("POST", *url+"/v1/accounts", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Idempotency-Key", key)
				resp, err = client.Do(req)
				if err == nil {
					break
				}
			}

			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				results["network error"]++
				netErrors[err.Error()]++
				return
			}
			defer resp.Body.Close()
			var out map[string]any
			json.NewDecoder(resp.Body).Decode(&out)
			label := fmt.Sprint(resp.StatusCode)
			if e, ok := out["error"]; ok {
				label += " " + fmt.Sprint(e)
			}
			if resp.StatusCode == http.StatusCreated {
				winners[fmt.Sprint(out["accountId"])] = true
			}
			results[label]++
		}(i)
	}
	t := time.Now()
	close(start)
	wg.Wait()

	fmt.Printf("%d concurrent signups for %q in %v\n", *n, *username, time.Since(t).Round(time.Millisecond))
	labels := make([]string, 0, len(results))
	for k := range results {
		labels = append(labels, k)
	}
	sort.Strings(labels)
	for _, k := range labels {
		fmt.Printf("  %-28s %d\n", k, results[k])
	}
	if retried > 0 {
		fmt.Printf("  (%d dropped connections were retried with the same Idempotency-Key)\n", retried)
	}
	for e, c := range netErrors {
		fmt.Printf("  network error x%d: %s\n", c, e)
	}
	switch len(winners) {
	case 1:
		for w := range winners {
			fmt.Printf("RESULT: exactly one winner (%s). Uniqueness held.\n", w)
		}
	case 0:
		fmt.Println("RESULT: no winner (name was already taken before this run).")
	default:
		fmt.Printf("RESULT: BUG! %d different accounts got the same name: %v\n", len(winners), winners)
	}
}