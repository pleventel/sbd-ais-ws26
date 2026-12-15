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

# Create the volume (explicit, so you can see it)
docker volume create orderdb-data

# Start the database
docker run -d \
  --name orderdb \
  --network host \
  --env-file debug.env \
  -v orderdb-data:/var/lib/postgresql/18/docker \
  postgres:18
  -p 5555:5555
```


## 4. Build & run Orderservice

> Build & run Orderservice container
>   - Use environment variables in oderservice

Run it with the following command:

```bash
docker build -t orderservice .
```

<details>
<summary><b>Output</b> of <code>docker build -t orderservice .</code></summary>

```text
[+] Building 1081.4s (13/13) FINISHED                            docker:default
 => [internal] load build definition from Dockerfile                       0.0s
 => => transferring dockerfile: 300B                                       0.0s
 => [internal] load metadata for docker.io/library/alpine:latest           2.4s
 => [internal] load metadata for docker.io/library/golang:1.27             1.6s
 => [internal] load .dockerignore                                          0.0s
 => => transferring context: 2B                                            0.0s
 => [builder 1/4] FROM docker.io/library/golang:1.27@sha256:69a6673773  1064.5s
 => => resolve docker.io/library/golang:1.27@sha256:69a66737734b5ce5a8fd0  0.0s
 => => sha256:52d38569f8eac605fc1a03ce3d4b697d345de82d1558528 126B / 126B  0.7s
 => => sha256:690722e8f1df5048295007d73ea58a54f9aa14d3b 71.31MB / 71.31MB  9.4s
 => => sha256:299a8534f335cda77fbe40ea636b09b9f35865 109.17MB / 109.17MB  11.5s
 => => sha256:c2acb1a7e2440113768de2c5a81ca8c6c89281a43 67.82MB / 67.82MB  8.7s
 => => sha256:f0be6780dc18eb58a60fabb4c8bedb0c3ea852f 25.65MB / 25.65MB  249.5s
 => => sha256:133e21d3e00f3d2179ee10bc16a86f143abd8d09d 49.41MB / 49.41MB  8.3s
 => => extracting sha256:133e21d3e00f3d2179ee10bc16a86f143abd8d09d42089b8  0.6s
 => => extracting sha256:f0be6780dc18eb58a60fabb4c8bedb0c3ea852f4f3c7d199  0.3s
 => => extracting sha256:c2acb1a7e2440113768de2c5a81ca8c6c89281a433d4e9f0  1.0s
 => => extracting sha256:299a8534f335cda77fbe40ea636b09b9f35865c8c17f08ad  1.2s
 => => extracting sha256:690722e8f1df5048295007d73ea58a54f9aa14d3b57620d0  1.9s
 => => extracting sha256:52d38569f8eac605fc1a03ce3d4b697d345de82d1558528a  0.0s
 => => extracting sha256:4f4fb700ef54461cfa02571ae0db9a0dc1e0cdb5577484a6  0.1s
 => [run 1/3] FROM docker.io/library/alpine:latest@sha256:69447917796609c  7.2s
 => => resolve docker.io/library/alpine:latest@sha256:69447917796609cfd4b  0.0s
 => => sha256:916b0eb93fdee80c2fba4dbe91e5d1bec47c7d8424a 3.87MB / 3.87MB  7.0s
 => => extracting sha256:916b0eb93fdee80c2fba4dbe91e5d1bec47c7d8424a3a15a  0.1s
 => [internal] load build context                                          0.1s
 => => transferring context: 45.40kB                                       0.0s
 => [run 2/3] WORKDIR /app                                                 0.0s
 => [builder 2/4] WORKDIR /app                                             0.6s
 => [builder 3/4] COPY . .                                                 0.1s
 => [builder 4/4] RUN chmod +x ./scripts/build-application.sh && ./scrip  11.6s
 => [run 3/3] COPY --from=builder /app/ordersystem /app/ordersystem        0.1s
 => exporting to image                                                     1.7s
 => => exporting layers                                                    1.3s
 => => exporting manifest sha256:30f35230c91139b1d7c60fa942e974feacbffa2f  0.0s
 => => exporting config sha256:1d5e043f4e77df2f06dd5bda8cdce71d68b7e4c960  0.0s
 => => exporting attestation manifest sha256:2d889c1c4f789a830ceac1f11c91  0.0s
 => => exporting manifest list sha256:44823483b4848d331addaa00b7df982f50e  0.0s
 => => naming to docker.io/library/orderservice:latest                     0.0s
 => => unpacking to docker.io/library/orderservice:latest                  0.2s
```
</details>


## Modified files

`repotsitory/db.go`, `Dockerfile`, `run.sh`, `README.md`.