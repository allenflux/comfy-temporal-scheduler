package repo

import (
	"fmt"
	"strings"

	"comfy-temporal-scheduler/internal/config"
	"comfy-temporal-scheduler/internal/model"

	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func NewDB(cfg config.DBConfig) (*gorm.DB, error) {
	driver := strings.ToLower(strings.TrimSpace(cfg.Driver))
	if driver == "" {
		driver = "mysql"
	}

	var dialector gorm.Dialector
	switch driver {
	case "mysql":
		dialector = mysql.Open(cfg.DSN)
	case "postgres", "postgresql":
		dialector = postgres.Open(cfg.DSN)
	default:
		return nil, fmt.Errorf("unsupported db driver: %s", cfg.Driver)
	}

	db, err := gorm.Open(dialector, &gorm.Config{
		Logger: logger.Default.LogMode(logger.Warn),
	})
	if err != nil {
		return nil, err
	}

	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}

	sqlDB.SetMaxOpenConns(cfg.MaxOpenConns)
	sqlDB.SetMaxIdleConns(cfg.MaxIdleConns)
	sqlDB.SetConnMaxLifetime(cfg.ConnMaxLifetime)

	if err := autoMigrateByDriver(db, driver); err != nil {
		return nil, err
	}

	return db, nil
}

func AutoMigrate(db *gorm.DB, driver string) error {
	driver = strings.ToLower(strings.TrimSpace(driver))
	if driver == "" {
		driver = "mysql"
	}
	return autoMigrateByDriver(db, driver)
}

func autoMigrateByDriver(db *gorm.DB, driver string) error {
	switch driver {
	case "mysql":
		return db.Set("gorm:table_options", "ENGINE=InnoDB").AutoMigrate(
			&model.DispatchTask{},
			&model.DispatchAttempt{},
		)
	case "postgres", "postgresql":
		return db.AutoMigrate(
			&model.DispatchTask{},
			&model.DispatchAttempt{},
		)
	default:
		return fmt.Errorf("unsupported db driver for automigrate: %s", driver)
	}
}
