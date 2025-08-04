package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"reflect"
	"sync"
	"time"

	"github.com/go-redis/redis/v8"
)

// DynamicConfig 标识可动态配置的字段
const DynamicConfigTag = "dynamic"

// ConfigCenter 配置中心
type ConfigCenter struct {
	rdb      *redis.Client
	mu       sync.RWMutex
	configs  map[string]interface{}
	watchers map[string][]func(key string, oldValue, newValue interface{})
	ctx      context.Context
	cancel   context.CancelFunc
}

// ConfigItem 配置项接口
type ConfigItem interface {
	GetConfigKey() string
	Validate() error
}

// 示例配置结构体
type DatabaseConfig struct {
	Host     string `json:"host" dynamic:"true"`      // 可动态修改
	Port     int    `json:"port" dynamic:"true"`      // 可动态修改
	Username string `json:"username" dynamic:"false"` // 不可动态修改
	Password string `json:"password" dynamic:"false"` // 不可动态修改
	Database string `json:"database" dynamic:"true"`  // 可动态修改
	MaxConns int    `json:"max_conns" dynamic:"true"` // 可动态修改
}

func (d *DatabaseConfig) GetConfigKey() string {
	return "database_config"
}

func (d *DatabaseConfig) Validate() error {
	if d.Host == "" {
		return fmt.Errorf("host cannot be empty")
	}
	if d.Port <= 0 || d.Port > 65535 {
		return fmt.Errorf("port must be between 1 and 65535")
	}
	return nil
}

// 应用配置结构体
type AppConfig struct {
	ServiceName string `json:"service_name" dynamic:"false"` // 不可动态修改
	LogLevel    string `json:"log_level" dynamic:"true"`     // 可动态修改
	Debug       bool   `json:"debug" dynamic:"true"`         // 可动态修改
	Timeout     int    `json:"timeout" dynamic:"true"`       // 可动态修改（秒）
}

func (a *AppConfig) GetConfigKey() string {
	return "app_config"
}

func (a *AppConfig) Validate() error {
	validLevels := map[string]bool{
		"debug": true, "info": true, "warn": true, "error": true,
	}
	if !validLevels[a.LogLevel] {
		return fmt.Errorf("invalid log level: %s", a.LogLevel)
	}
	return nil
}

// NewConfigCenter 创建配置中心实例
func NewConfigCenter(redisAddr, password string, db int) *ConfigCenter {
	rdb := redis.NewClient(&redis.Options{
		Addr:     redisAddr,
		Password: password,
		DB:       db,
	})

	ctx, cancel := context.WithCancel(context.Background())

	return &ConfigCenter{
		rdb:      rdb,
		configs:  make(map[string]interface{}),
		watchers: make(map[string][]func(string, interface{}, interface{})),
		ctx:      ctx,
		cancel:   cancel,
	}
}

// RegisterConfig 注册配置
func (cc *ConfigCenter) RegisterConfig(config ConfigItem) error {
	cc.mu.Lock()
	defer cc.mu.Unlock()

	key := config.GetConfigKey()
	
	// 验证配置
	if err := config.Validate(); err != nil {
		return fmt.Errorf("config validation failed: %w", err)
	}

	// 检查哪些字段可以动态修改
	dynamicFields := cc.getDynamicFields(config)
	log.Printf("Config '%s' registered with dynamic fields: %v", key, dynamicFields)

	// 存储配置
	cc.configs[key] = config

	// 将配置推送到Redis
	data, err := json.Marshal(config)
	if err != nil {
		return fmt.Errorf("failed to marshal config: %w", err)
	}

	if err := cc.rdb.Set(cc.ctx, key, data, 0).Err(); err != nil {
		return fmt.Errorf("failed to set config in redis: %w", err)
	}

	return nil
}

// getDynamicFields 获取可动态修改的字段
func (cc *ConfigCenter) getDynamicFields(config interface{}) []string {
	var dynamicFields []string
	
	v := reflect.ValueOf(config)
	if v.Kind() == reflect.Ptr {
		v = v.Elem()
	}
	
	t := v.Type()
	for i := 0; i < v.NumField(); i++ {
		field := t.Field(i)
		tag := field.Tag.Get(DynamicConfigTag)
		
		if tag == "true" {
			dynamicFields = append(dynamicFields, field.Name)
		}
	}
	
	return dynamicFields
}

// UpdateConfig 更新配置（只更新标记为dynamic的字段）
func (cc *ConfigCenter) UpdateConfig(key string, updates map[string]interface{}) error {
	cc.mu.Lock()
	defer cc.mu.Unlock()

	config, exists := cc.configs[key]
	if !exists {
		return fmt.Errorf("config '%s' not found", key)
	}

	// 创建配置的副本
	configValue := reflect.ValueOf(config)
	if configValue.Kind() == reflect.Ptr {
		configValue = configValue.Elem()
	}
	
	configType := configValue.Type()
	newConfig := reflect.New(configType).Elem()
	newConfig.Set(configValue)

	// 验证和更新字段
	for fieldName, newValue := range updates {
		field := newConfig.FieldByName(fieldName)
		if !field.IsValid() {
			return fmt.Errorf("field '%s' not found in config", fieldName)
		}

		// 检查字段是否可以动态修改
		structField, _ := configType.FieldByName(fieldName)
		dynamicTag := structField.Tag.Get(DynamicConfigTag)
		
		if dynamicTag != "true" {
			return fmt.Errorf("field '%s' is not marked as dynamic", fieldName)
		}

		// 类型转换和设置
		if err := cc.setFieldValue(field, newValue); err != nil {
			return fmt.Errorf("failed to set field '%s': %w", fieldName, err)
		}
	}

	// 验证更新后的配置
	newConfigPtr := newConfig.Addr().Interface().(ConfigItem)
	if err := newConfigPtr.Validate(); err != nil {
		return fmt.Errorf("updated config validation failed: %w", err)
	}

	// 保存旧配置用于回调
	oldConfig := cc.configs[key]

	// 更新配置
	cc.configs[key] = newConfigPtr

	// 推送到Redis
	data, err := json.Marshal(newConfigPtr)
	if err != nil {
		return fmt.Errorf("failed to marshal updated config: %w", err)
	}

	if err := cc.rdb.Set(cc.ctx, key, data, 0).Err(); err != nil {
		return fmt.Errorf("failed to update config in redis: %w", err)
	}

	// 发布配置变更通知
	changeNotification := map[string]interface{}{
		"key":     key,
		"updates": updates,
		"timestamp": time.Now().Unix(),
	}
	
	notificationData, _ := json.Marshal(changeNotification)
	cc.rdb.Publish(cc.ctx, fmt.Sprintf("config_change:%s", key), notificationData)

	// 调用监听器
	if watchers, exists := cc.watchers[key]; exists {
		for _, watcher := range watchers {
			go watcher(key, oldConfig, newConfigPtr)
		}
	}

	log.Printf("Config '%s' updated successfully", key)
	return nil
}

// setFieldValue 设置字段值（处理类型转换）
func (cc *ConfigCenter) setFieldValue(field reflect.Value, value interface{}) error {
	if !field.CanSet() {
		return fmt.Errorf("field cannot be set")
	}

	valueType := field.Type()
	inputValue := reflect.ValueOf(value)

	// 处理类型转换
	switch valueType.Kind() {
	case reflect.String:
		if inputValue.Kind() == reflect.String {
			field.SetString(inputValue.String())
		} else {
			field.SetString(fmt.Sprintf("%v", value))
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if inputValue.Kind() == reflect.Float64 {
			field.SetInt(int64(inputValue.Float()))
		} else if inputValue.CanInt() {
			field.SetInt(inputValue.Int())
		} else {
			return fmt.Errorf("cannot convert %v to int", value)
		}
	case reflect.Bool:
		if inputValue.Kind() == reflect.Bool {
			field.SetBool(inputValue.Bool())
		} else {
			return fmt.Errorf("cannot convert %v to bool", value)
		}
	default:
		return fmt.Errorf("unsupported field type: %v", valueType.Kind())
	}

	return nil
}

// GetConfig 获取配置
func (cc *ConfigCenter) GetConfig(key string) (interface{}, bool) {
	cc.mu.RLock()
	defer cc.mu.RUnlock()
	
	config, exists := cc.configs[key]
	return config, exists
}

// AddWatcher 添加配置变更监听器
func (cc *ConfigCenter) AddWatcher(key string, watcher func(key string, oldValue, newValue interface{})) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	
	cc.watchers[key] = append(cc.watchers[key], watcher)
}

// StartWatching 启动配置变更监听
func (cc *ConfigCenter) StartWatching() error {
	// 订阅所有配置变更
	pubsub := cc.rdb.PSubscribe(cc.ctx, "config_change:*")
	defer pubsub.Close()

	log.Println("Started watching for config changes...")

	for {
		select {
		case <-cc.ctx.Done():
			return cc.ctx.Err()
		default:
			msg, err := pubsub.ReceiveMessage(cc.ctx)
			if err != nil {
				log.Printf("Error receiving message: %v", err)
				continue
			}

			var notification map[string]interface{}
			if err := json.Unmarshal([]byte(msg.Payload), &notification); err != nil {
				log.Printf("Error unmarshaling notification: %v", err)
				continue
			}

			log.Printf("Received config change notification: %v", notification)
		}
	}
}

// Close 关闭配置中心
func (cc *ConfigCenter) Close() error {
	cc.cancel()
	return cc.rdb.Close()
}

// 使用示例
func main() {
	// 创建配置中心
	configCenter := NewConfigCenter("localhost:6379", "", 0)
	defer configCenter.Close()

	// 注册数据库配置
	dbConfig := &DatabaseConfig{
		Host:     "localhost",
		Port:     3306,
		Username: "admin",
		Password: "password",
		Database: "myapp",
		MaxConns: 100,
	}

	if err := configCenter.RegisterConfig(dbConfig); err != nil {
		log.Fatalf("Failed to register database config: %v", err)
	}

	// 注册应用配置
	appConfig := &AppConfig{
		ServiceName: "my-service",
		LogLevel:    "info",
		Debug:       false,
		Timeout:     30,
	}

	if err := configCenter.RegisterConfig(appConfig); err != nil {
		log.Fatalf("Failed to register app config: %v", err)
	}

	// 添加配置变更监听器
	configCenter.AddWatcher("database_config", func(key string, oldValue, newValue interface{}) {
		log.Printf("Database config changed from %+v to %+v", oldValue, newValue)
	})

	configCenter.AddWatcher("app_config", func(key string, oldValue, newValue interface{}) {
		log.Printf("App config changed from %+v to %+v", oldValue, newValue)
	})

	// 启动配置监听（在goroutine中）
	go func() {
		if err := configCenter.StartWatching(); err != nil {
			log.Printf("Config watching stopped: %v", err)
		}
	}()

	// 模拟配置更新
	go func() {
		time.Sleep(5 * time.Second)

		// 更新数据库配置（只能更新标记为dynamic的字段）
		updates := map[string]interface{}{
			"Host":     "newhost.com",
			"Port":     3307,
			"Database": "newdb",
			"MaxConns": 200,
		}

		if err := configCenter.UpdateConfig("database_config", updates); err != nil {
			log.Printf("Failed to update database config: %v", err)
		}

		time.Sleep(2 * time.Second)

		// 尝试更新不可动态修改的字段（应该失败）
		invalidUpdates := map[string]interface{}{
			"Username": "newuser", // 这个字段标记为dynamic="false"，应该失败
		}

		if err := configCenter.UpdateConfig("database_config", invalidUpdates); err != nil {
			log.Printf("Expected error when updating non-dynamic field: %v", err)
		}

		// 更新应用配置
		appUpdates := map[string]interface{}{
			"LogLevel": "debug",
			"Debug":    true,
			"Timeout":  60,
		}

		if err := configCenter.UpdateConfig("app_config", appUpdates); err != nil {
			log.Printf("Failed to update app config: %v", err)
		}
	}()

	// 获取和使用配置
	if config, exists := configCenter.GetConfig("database_config"); exists {
		dbConf := config.(*DatabaseConfig)
		log.Printf("Current database config: %+v", dbConf)
	}

	// 运行一段时间来观察配置变更
	time.Sleep(15 * time.Second)
	log.Println("Example completed")
}
