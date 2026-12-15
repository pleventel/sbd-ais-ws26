# Exercise 4 &ndash; Solution

## 1. Prepopulate database in code

> Prepopulate database in code.

`NewDatabaseHandler()` already calls `dbConn.AutoMigrate(&model.Drink{}, &model.Order{})` and then `prepopulate(dbConn)`, which skips seeding if any `Drink` rows already exist.

**Algorithm:**
1. Create sample `model.Drink` entries (`Name`, `Price`, `Description`). (Note that `Name` has a `unique, not null` constraint.)
2. Insert the drinks with `dbConn.Create(&drinks)` so GORM populates their generated `ID`s.
3. Create sample `model.Order` entries referencing those drink `ID`s via `DrinkID` (with `Amount` set) and insert them with `dbConn.Create(&orders)`.   

In `repository/db.go`, the finalized function looks as follows:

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


	drinks := []model.Drink{
		{Name: "Club Mate", Price: 3.50, Description: "Sparkling yerba mate"},
		{Name: "Apfelschorle", Price: 3.20, Description: "Apple juice and sparkling water"},
	}
	if err := dbConn.Create(&drinks).Error; err != nil {
		return err
	}

	orders := []model.Order{
		{Amount: 2, DrinkID: drinks[0].ID},
		{Amount: 1, DrinkID: drinks[1].ID},
	}
	if err := dbConn.Create(&orders).Error; err != nil {
		return err
	}

	return nil
}
```


## 2. Create multi-stage Dockerfile

> Create multi-stage Dockerfile
> - First stage (`builder`) should compile the application
>   - Use `golang:1.27` as base image for the `builder` stage
>   - During the first stage copy all contents to `/app` directory and execute the `scripts/build-application.sh` script
>   - The `script/build-application.sh` creates a binary located at `/app/ordersystem`
> - Second stage should copy the compiled binary from `builder` and start the application on container run
>   - Use `alpine` as base image for the `run` stage

**Stage 1 (`builder`):**
```dockerfile
FROM golang:1.27 AS builder

WORKDIR /app
COPY . .
RUN chmod +x ./scripts/build-application.sh && ./scripts/build-application.sh
```

**Stage 2 (`run`):**
```dockerfile
FROM alpine:latest AS run

WORKDIR /app
COPY --from=builder /app/ordersystem /app/ordersystem

EXPOSE 3000
CMD ["/app/ordersystem"]
```


## 3. Start a PostgreSQL docker container
> Start a PostgreSQL docker container (`postgres:18`) using plain docker commands
> - Use environment variables in db
> - Map the PostgreSQL storage (`/var/lib/postgresql/18/docker`) to a Docker volume to make it persistent
> - Connect a database viewer to the db ([GoLand](https://www.jetbrains.com/help/go/quick-start-with-database-functionality.html), [VSCode](https://marketplace.visualstudio.com/items?itemName=ms-ossdata.vscode-pgsql), [DBeaver](https://dbeaver.io/))

**Create the docker container:**
```bash
cd Exc_4/solution

# Create the volume
docker volume create orderdb-data

# Create the network
docker network create order-net

# Start the database
docker run -d \
  --name orderdb \
  --network order-net \
  --env-file debug.env \
  -v orderdb-data:/var/lib/postgresql/18/docker \
  postgres:18
```


## 4. Build & run Orderservice

> Build & run Orderservice container
>   - Use environment variables in oderservice

Run it with the following commands:

```bash
docker run -d \
  --name orderservice \
  --network order-net \
  --env-file debug.env \
  -p 3000:3000 \
  orderservice
```

First, we need to build the container and then also assign it to port 3000 seperately.

<details>
<summary><b>Output</b> of <code>docker build -t orderservice .</code></summary>

```text
[+] Building 14.9s (13/13) FINISHED                              docker:default
 => [internal] load build definition from Dockerfile                       0.0s
 => => transferring dockerfile: 300B                                       0.0s
 => [internal] load metadata for docker.io/library/alpine:latest           1.0s
 => [internal] load metadata for docker.io/library/golang:1.27             1.7s
 => [internal] load .dockerignore                                          0.0s
 => => transferring context: 2B                                            0.0s
 => [internal] load build context                                          0.0s
 => => transferring context: 8.53kB                                        0.0s
 => [run 1/3] FROM docker.io/library/alpine:latest@sha256:69447917796609c  0.0s
 => => resolve docker.io/library/alpine:latest@sha256:69447917796609cfd4b  0.0s
 => [builder 1/4] FROM docker.io/library/golang:1.27@sha256:69a66737734b5  0.0s
 => => resolve docker.io/library/golang:1.27@sha256:69a66737734b5ce5a8fd0  0.0s
 => CACHED [builder 2/4] WORKDIR /app                                      0.0s
 => [builder 3/4] COPY . .                                                 0.0s
 => [builder 4/4] RUN chmod +x ./scripts/build-application.sh && ./scrip  13.0s
 => CACHED [run 2/3] WORKDIR /app                                          0.0s
 => CACHED [run 3/3] COPY --from=builder /app/ordersystem /app/ordersyste  0.0s
 => exporting to image                                                     0.1s
 => => exporting layers                                                    0.0s
 => => exporting manifest sha256:30f35230c91139b1d7c60fa942e974feacbffa2f  0.0s
 => => exporting config sha256:1d5e043f4e77df2f06dd5bda8cdce71d68b7e4c960  0.0s
 => => exporting attestation manifest sha256:aa0cf381896178e17410dbf7bf0f  0.0s
 => => exporting manifest list sha256:3a0867068293a705eb6833f48f7fef5495c  0.0s
 => => naming to docker.io/library/orderservice:latest                     0.0s
 => => unpacking to docker.io/library/orderservice:latest                  0.0s
```
</details>


## Modified files

This folder is a copy of the `skeleton/` folder. From there, the following files have been modified: `repotsitory/db.go`, `debug.env`, `Dockerfile` and `run.sh`. Additionally, a `README.md` have been added.
