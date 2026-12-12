package repository

import (
	"errors"
	"fmt"
	"log/slog"
	"ordersystem/model"
	"os"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

type DatabaseHandler struct {
	dbConn *gorm.DB
}

func NewDatabaseHandler() (*DatabaseHandler, error) {
	slog.Info("Connecting to database")
	// connect to db
	dsn, err := getDsn()
	if err != nil {
		return nil, err
	}
	dbConn, err := gorm.Open(postgres.New(postgres.Config{DSN: dsn}), &gorm.Config{})
	if err != nil {
		return nil, err
	}
	// create tables and migrate
	err = dbConn.AutoMigrate(&model.Drink{}, &model.Order{})
	if err != nil {
		return nil, err
	}
	// add test data to db
	err = prepopulate(dbConn)
	if err != nil {
		return nil, err
	}
	return &DatabaseHandler{dbConn: dbConn}, nil
}

func getDsn() (string, error) {
	dbUser, ok := os.LookupEnv("POSTGRES_USER")
	if !ok {
		return "", errors.New("environment variable 'POSTGRES_USER' is not set")
	}
	dbPw, ok := os.LookupEnv("POSTGRES_PASSWORD")
	if !ok {
		return "", errors.New("environment variable 'POSTGRES_PASSWORD' is not set")
	}
	dbName, ok := os.LookupEnv("POSTGRES_DB")
	if !ok {
		return "", errors.New("environment variable 'POSTGRES_DB' is not set")
	}
	dbPort, ok := os.LookupEnv("PGPORT")
	if !ok {
		return "", errors.New("environment variable 'PGPORT' is not set")
	}
	dbHost, ok := os.LookupEnv("DB_HOST")
	if !ok {
		return "", errors.New("environment variable 'DB_HOST' is not set")
	}
	dsn := fmt.Sprintf("host=%s user=%s password=%s dbname=%s port=%s",
		dbHost, dbUser, dbPw, dbName, dbPort)
	return dsn, nil
}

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

func (db *DatabaseHandler) GetDrinks() (drinks []model.Drink, err error) {
	err = db.dbConn.Find(&drinks).Error
	if err != nil {
		return nil, err
	}
	return drinks, nil
}

func (db *DatabaseHandler) GetOrders() (orders []model.Order, err error) {
	err = db.dbConn.Find(&orders).Error
	if err != nil {
		return nil, err
	}
	return orders, nil
}

const totalledStmt = `SELECT drink_id, SUM(amount) AS total_amount_ordered FROM orders WHERE deleted_at IS NULL GROUP BY drink_id ORDER BY drink_id;`

func (db *DatabaseHandler) GetTotalledOrders() (totals []model.DrinkOrderTotal, err error) {
	err = db.dbConn.Raw(totalledStmt).Scan(&totals).Error
	if err != nil {
		return nil, err
	}
	return totals, nil
}

func (db *DatabaseHandler) AddOrder(order *model.Order) error {
	err := db.dbConn.Create(order).Error
	if err != nil {
		return err
	}
	return nil
}
