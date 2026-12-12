# Exercise 4 &ndash; Solution

## Phase 1 – Start PostgreSQL by hand

```bash
cd Exc_4/solution

# Create the volume (explicit, so you can see it)
docker volume create orderdb-data

# Start the database
docker run -d \
  --name orderdb \
  --network host \
  --env-file debug.env \
  -v orderdb-data:/var/lib/postgresql/18/docker \
  postgres:18
```

### What is happening?

docker first looks for `postgres:18` locally, but as it doesn't find it, it pulls it from docker hub (this only happens for the first time).
Docker then creates an image at the data directory and injects the configs (variables) from `debug.env`.
The entrypoint sees an empty directory, so `initdb` will start a temporary server, creates the database `order` and then stops the temp server. The final server is available now on the TCP port.
The command `--network host` puts this port directly on the machine that it was run on.

### Checks

```bash
docker ps                      # orderdb should be "Up"
docker logs orderdb | tail -5  # expect: "database system is ready to accept connections"
docker exec orderdb psql -U docker -d order -c '\conninfo'
```

Everything ran without issues.
<details>

<summary style="font-weight: bold">Outputs</summary>

1. `docker ps` &mdash; the container showed up.
2. `docker logs orderdb | tail -5`:
    ```text
    initdb: warning: enabling "trust" authentication for local connections
    initdb: hint: You can change this by editing pg_hba.conf or using the option -A, or --auth-local and --auth-host, the next time you run initdb.
    2026-12-12 11:01:52.173 UTC [1] LOG:  starting PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5) on x86_64-pc-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit
    2026-12-12 11:01:52.174 UTC [1] LOG:  listening on IPv4 address "0.0.0.0", port 5555
    2026-12-12 11:01:52.174 UTC [1] LOG:  listening on IPv6 address "::", port 5555
    2026-12-12 11:01:52.177 UTC [1] LOG:  listening on Unix socket "/var/run/postgresql/.s.PGSQL.5555"
    2026-12-12 11:01:52.183 UTC [74] LOG:  database system was shut down at 2026-12-12 11:01:52 UTC
    2026-12-12 11:01:52.188 UTC [1] LOG:  database system is ready to accept connections
    done
    server stopped

    PostgreSQL init process complete; ready for start up.
    ```

3. `docker exec orderdb psql -U docker -d order -c '\conninfo'`:
    ```text
            Connection Information
        Parameter       |        Value        
    ----------------------+---------------------
    Database             | order
    Client User          | docker
    Socket Directory     | /var/run/postgresql
    Server Port          | 5555
    Options              | 
    Protocol Version     | 3.0
    Password Used        | false
    GSSAPI Authenticated | false
    Backend PID          | 87
    SSL Connection       | false
    Superuser            | on
    Hot Standby          | off
    (12 rows)
    ```

</details>

## Phase 2 – Connect a database viewer

I used **VS Code Microsoft's PostgreSQL extention**.

I used the following connection settings (as defined in `debug.env`):

| Field | Value |
| ----- | ----- |
| Host/Server Name | `127.0.0.1` |
| Port <sup>1, 2</sup>| `5555` |
| Database | `order` |
| User | `docker` |
| Password | `docker` |
| Connection Name <sup>3</sup> | `orderdb (local)` |

Clicking on **Test Connection**, then **Save & Connect**. This ran without any issues, errors.

**What to see now:** the database `order` exists but is **empty** (no tables!). The tables are created by the Go code (`AutoMigrate`) in the next phases. → That's expected, not an error.

---
<sup>1</sup>: port `5432` could also be used also, but I rather used `PGPORT` from `debug.env`.

<sup>2</sup>: is to be set in *Advanced* settings.

<sup>3</sup>: this is optional.

## Phase 3 – Prepopulate the database in code

Updated `prepopulate` function the `Exc_4/solution/repository/db.go` file:

```go
func prepopulate(dbConn *gorm.DB) error {
	// check if prepopulate has already run once
	var exists bool
	err := dbConn.Model(&model.Drink{}).
		Select("count(*) > 0").
		Find(&exists).
		Error
	if err != nil {
		return err
	}
	if exists {
		// don't prepopulate if has already run
		return nil
	}

	return dbConn.Transaction(func(tx *gorm.DB) error {
		// create drink menu
		// (the frontend has 8 bar colours, so we create at most 8 drinks)
		drinks := []model.Drink{
			{Name: "Espresso", Price: 2.50, Description: "Short, strong and black"},
			{Name: "Cappuccino", Price: 3.20, Description: "Espresso with steamed milk foam"},
			{Name: "Iced Tea", Price: 2.80, Description: "Peach flavoured, served cold"},
			{Name: "Club Mate", Price: 3.00, Description: "The hacker's favourite"},
			{Name: "Orange Juice", Price: 3.50, Description: "Freshly squeezed"},
			{Name: "Beer", Price: 4.20, Description: "0.5l lager from the tap"},
			{Name: "Aperol Spritz", Price: 6.50, Description: "Aperol, prosecco and soda"},
			{Name: "Bloody Mary", Price: 7.00, Description: "The official Hungover Games survival kit"},
		}
		// After Create, GORM has written the generated primary keys back into
		// the slice, so drinks[i].ID can be used as foreign key below.
		if err := tx.Create(&drinks).Error; err != nil {
			return err
		}

		// create orders
		// Fixed seed -> the same "random" data on every fresh database
		// (reproducible screenshots, reproducible bugs).
		rng := rand.New(rand.NewPCG(42, 1024))
		const orderCount = 40
		now := time.Now()
		orders := make([]model.Order, 0, orderCount)
		for i := 0; i < orderCount; i++ {
			// spread the orders over the last ~5 days (one every 3 hours), oldest first,
			// so that the "Cumulative Orders Over Time" chart shows a real curve.
			// CreatedAt is set explicitly; GORM only fills it automatically if it is zero.
			ts := now.Add(-time.Duration(orderCount-i) * 3 * time.Hour)
			orders = append(orders, model.Order{
				Base:    model.Base{CreatedAt: ts, UpdatedAt: ts},
				Amount:  uint64(rng.IntN(4) + 1), // 1..4 drinks per order
				DrinkID: drinks[rng.IntN(len(drinks))].ID,
			})
		}
		return tx.Create(&orders).Error
	})
}
```