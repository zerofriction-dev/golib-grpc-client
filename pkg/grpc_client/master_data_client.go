package grpcclient

import (
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/gofiber/fiber/v2"
	"github.com/google/uuid"
	"github.com/zerofriction-dev/golib-grpc-client/pkg/grpc_client/proto/master_data"
	emptypb "google.golang.org/protobuf/types/known/emptypb"
)

type (
	// GrpcClientMasterData exposes master data lookups along with cache management helpers.
	GrpcClientMasterData interface {
		GetProvinceById(id int) (*master_data.GetProvinceByIdRes, error)
		GetDistrictById(id int) (*master_data.GetDistrictByIdRes, error)
		GetSubDistrictById(id int) (*master_data.GetSubDistrictByIdRes, error)
		GetColorById(id uuid.UUID) (*master_data.GetColorRes, error)
		GetColors() ([]*master_data.GetColorRes, error)
		GetBrandById(id uuid.UUID) (*BrandResponse, error)
		GetModelById(id uuid.UUID) (*ModelResponse, error)

		Provinces() (map[uint32]*master_data.GetProvinceByIdRes, error)
		Districts() (map[uint32]*master_data.GetDistrictByIdRes, error)
		SubDistricts() (map[uint32]*master_data.GetSubDistrictByIdRes, error)

		GetProvince(id uint32) (*master_data.GetProvinceByIdRes, error)
		GetDistrict(id uint32) (*master_data.GetDistrictByIdRes, error)
		GetSubDistrict(id uint32) (*master_data.GetSubDistrictByIdRes, error)

		GetAllBrand() ([]*BrandResponse, error)
		GetAllModel(brandId *uuid.UUID) ([]*ModelResponse, error)

		ReloadCache() error
		InitFiberRoute(opts ...CacheOption) error
		UseClient(client master_data.MasterDataClient, ctx context.Context)
	}

	masterData struct {
		client master_data.MasterDataClient
		ctx    context.Context

		provinces    map[uint32]*master_data.GetProvinceByIdRes
		districts    map[uint32]*master_data.GetDistrictByIdRes
		subDistricts map[uint32]*master_data.GetSubDistrictByIdRes

		cacheOnce sync.Once
		cacheErr  error

		mu sync.RWMutex
	}

	BrandResponse struct {
		Id            uuid.UUID `json:"id"`
		Name          string    `json:"name"`
		IsActive      bool      `json:"isActive"`
		ImagePath     *string   `json:"imagePath"`
		ThumbnailPath *string   `json:"thumbnailPath"`
	}

	ModelResponse struct {
		Id       uuid.UUID `json:"id"`
		Name     string    `json:"name"`
		IsActive bool      `json:"isActive"`
		BrandId  uuid.UUID `json:"brandId"`
	}

	cacheOptions struct {
		fiberRouter fiber.Router
		fiberPath   string
		methods     []string
	}
)

var (
	masterDataInstance *masterData
	masterDataOnce     sync.Once
)

// CacheOption configures cache initialization behaviour.
type CacheOption func(*cacheOptions)

// WithFiberRoute automatically registers a webhook on the given router that triggers ReloadCache.
func WithFiberRoute(router fiber.Router, path string, methods ...string) CacheOption {
	return func(opts *cacheOptions) {
		opts.fiberRouter = router
		opts.fiberPath = path
		opts.methods = methods
	}
}

// NewMasterDataClient initializes (or updates) the shared master data client and returns it.
func NewMasterDataClient(client master_data.MasterDataClient, ctx context.Context) GrpcClientMasterData {
	instance := GetInstance()
	instance.UseClient(client, ctx)
	if err := instance.loaded(); err != nil {
		fmt.Printf("NewMasterDataClient error: %v", err)
	}
	return instance
}

// GetInstance returns a singleton wrapper that lazily hydrates master-data lookup tables.
func GetInstance() *masterData {
	masterDataOnce.Do(func() {
		masterDataInstance = &masterData{}
	})
	return masterDataInstance
}

// UseClient wires the underlying gRPC client implementation. It resets any cached state.
func (c *masterData) UseClient(client master_data.MasterDataClient, ctx context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if ctx == nil {
		ctx = context.Background()
	}

	c.client = client
	c.ctx = ctx
	c.cacheErr = nil
	c.provinces = nil
	c.districts = nil
	c.subDistricts = nil
	c.cacheOnce = sync.Once{}
}

// InitFiberRoute forces the cache to load immediately. Optional CacheOptions can be provided (e.g. webhook registration).
func (c *masterData) InitFiberRoute(opts ...CacheOption) error {
	if len(opts) == 0 {
		return nil
	}

	var cfg cacheOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	c.registerFiberRoute(cfg)
	return nil
}

// ReloadCache clears existing data and fetches a new snapshot from the upstream service.
func (c *masterData) ReloadCache() error {
	c.mu.Lock()
	c.cacheOnce = sync.Once{}
	c.cacheErr = nil
	c.provinces = nil
	c.districts = nil
	c.subDistricts = nil
	c.mu.Unlock()

	return c.loaded()
}

// GetProvinceById proxies the gRPC call.
func (c *masterData) GetProvinceById(id int) (*master_data.GetProvinceByIdRes, error) {
	if err := c.ensureClient(); err != nil {
		return nil, err
	}

	item, err := c.client.GetProvinceById(c.ctx, &master_data.GetProvinceByIdReq{ProvinceId: uint32(id)})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// GetDistrictById proxies the gRPC call.
func (c *masterData) GetDistrictById(id int) (*master_data.GetDistrictByIdRes, error) {
	if err := c.ensureClient(); err != nil {
		return nil, err
	}

	item, err := c.client.GetDistrictById(c.ctx, &master_data.GetDistrictByIdReq{DistrictId: uint32(id)})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// GetSubDistrictById proxies the gRPC call.
func (c *masterData) GetSubDistrictById(id int) (*master_data.GetSubDistrictByIdRes, error) {
	if err := c.ensureClient(); err != nil {
		return nil, err
	}

	item, err := c.client.GetSubDistrictById(c.ctx, &master_data.GetSubDistrictByIdReq{Id: uint32(id)})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// GetColorById proxies the gRPC call.
func (c *masterData) GetColorById(id uuid.UUID) (*master_data.GetColorRes, error) {
	if err := c.ensureClient(); err != nil {
		return nil, err
	}

	item, err := c.client.GetColorById(c.ctx, &master_data.GetColorByIdReq{Id: id.String()})
	if err != nil {
		return nil, err
	}

	return item, nil
}

// GetColors streams all colors from the upstream service.
func (c *masterData) GetColors() ([]*master_data.GetColorRes, error) {
	if err := c.ensureClient(); err != nil {
		return nil, err
	}

	stream, err := c.client.GetColors(c.ctx, &emptypb.Empty{})
	if err != nil {
		return nil, err
	}

	var res []*master_data.GetColorRes
	for {
		item, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if item != nil {
			res = append(res, item)
		}
	}
	return res, nil
}

// GetBrandById wraps the gRPC call and converts response to Rich struct.
func (c *masterData) GetBrandById(id uuid.UUID) (*BrandResponse, error) {
	if err := c.ensureClient(); err != nil {
		return nil, err
	}

	item, err := c.client.GetBrandById(c.ctx, &master_data.GetBrandByIdReq{Id: id.String()})
	if err != nil {
		return nil, err
	}

	brandID, parseErr := uuid.Parse(item.Id)
	if parseErr != nil {
		return nil, fmt.Errorf("parse brand id: %w", parseErr)
	}

	brand := BrandResponse{
		Id:       brandID,
		Name:     item.Name,
		IsActive: item.IsActive,
		ImagePath: func(imagePath string) *string {
			if imagePath == "" {
				return nil
			}
			return &imagePath
		}(item.ImagePath),
		ThumbnailPath: func(thumbnailPath string) *string {
			if thumbnailPath == "" {
				return nil
			}
			return &thumbnailPath
		}(item.ThumbnailPath),
	}

	return &brand, nil
}

// GetModelById wraps the gRPC call and converts response to Rich struct.
func (c *masterData) GetModelById(id uuid.UUID) (*ModelResponse, error) {
	if err := c.ensureClient(); err != nil {
		return nil, err
	}

	item, err := c.client.GetModelById(c.ctx, &master_data.GetModelByIdReq{Id: id.String()})
	if err != nil {
		return nil, err
	}

	modelID, parseErr := uuid.Parse(item.Id)
	if parseErr != nil {
		return nil, fmt.Errorf("parse model id: %w", parseErr)
	}

	brandID, brandErr := uuid.Parse(item.BrandId)
	if brandErr != nil {
		return nil, fmt.Errorf("parse brand id: %w", brandErr)
	}

	model := ModelResponse{
		Id:       modelID,
		Name:     item.Name,
		IsActive: item.IsActive,
		BrandId:  brandID,
	}

	return &model, nil
}

// Provinces returns a copy of the cached province map.
func (c *masterData) Provinces() (map[uint32]*master_data.GetProvinceByIdRes, error) {
	if err := c.loaded(); err != nil {
		return nil, err
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	return copyProvinceMap(c.provinces), nil
}

// Districts returns a copy of the cached district map.
func (c *masterData) Districts() (map[uint32]*master_data.GetDistrictByIdRes, error) {
	if err := c.loaded(); err != nil {
		return nil, err
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	return copyDistrictMap(c.districts), nil
}

// SubDistricts returns a copy of the cached sub-district map.
func (c *masterData) SubDistricts() (map[uint32]*master_data.GetSubDistrictByIdRes, error) {
	if err := c.loaded(); err != nil {
		return nil, err
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	return copySubDistrictMap(c.subDistricts), nil
}

// GetProvince returns a single cached province entry.
func (c *masterData) GetProvince(id uint32) (*master_data.GetProvinceByIdRes, error) {
	if err := c.loaded(); err != nil {
		return nil, err
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.provinces[id], nil
}

// GetDistrict returns a single cached district entry.
func (c *masterData) GetDistrict(id uint32) (*master_data.GetDistrictByIdRes, error) {
	if err := c.loaded(); err != nil {
		return nil, err
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.districts[id], nil
}

// GetSubDistrict returns a single cached sub-district entry.
func (c *masterData) GetSubDistrict(id uint32) (*master_data.GetSubDistrictByIdRes, error) {
	if err := c.loaded(); err != nil {
		return nil, err
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.subDistricts[id], nil
}
func (c *masterData) GetAllBrand() ([]*BrandResponse, error) {
	stream, err := c.client.GetAllBrand(c.ctx, &emptypb.Empty{})
	if err != nil {
		return nil, err
	}

	var res []*BrandResponse
	for {
		item, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if item == nil {
			continue
		}

		id, parseErr := uuid.Parse(item.Id)
		if parseErr != nil {
			continue
		}

		brand := &BrandResponse{
			Id:       id,
			Name:     item.Name,
			IsActive: item.IsActive,
			ImagePath: func(imagePath string) *string {
				if imagePath == "" {
					return nil
				}
				return &imagePath
			}(item.ImagePath),
			ThumbnailPath: func(thumbnailPath string) *string {
				if thumbnailPath == "" {
					return nil
				}
				return &thumbnailPath
			}(item.ThumbnailPath),
		}
		res = append(res, brand)
	}

	return res, nil
}

func (c *masterData) GetAllModel(brandId *uuid.UUID) ([]*ModelResponse, error) {
	req := &master_data.GetAllModelReq{}
	if brandId != nil && *brandId != uuid.Nil {
		req.BrandId = brandId.String()
	}

	stream, err := c.client.GetAllModel(c.ctx, req)
	if err != nil {
		return nil, err
	}

	var res []*ModelResponse
	for {
		item, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if item == nil {
			continue
		}

		id, parseErr := uuid.Parse(item.Id)
		if parseErr != nil {
			continue
		}

		brandUUID := uuid.Nil
		if item.BrandId != "" {
			if parsedBrand, err := uuid.Parse(item.BrandId); err == nil {
				brandUUID = parsedBrand
			}
		}

		model := &ModelResponse{
			Id:       id,
			Name:     item.Name,
			IsActive: item.IsActive,
			BrandId:  brandUUID,
		}
		res = append(res, model)
	}

	return res, nil
}

// ensureClient validates that the underlying client & context have been configured.
func (c *masterData) ensureClient() error {
	c.mu.RLock()
	client := c.client
	ctx := c.ctx
	c.mu.RUnlock()

	if client == nil {
		return fmt.Errorf("master data client is not initialized")
	}
	if ctx == nil {
		c.mu.Lock()
		if c.ctx == nil {
			c.ctx = context.Background()
		}
		c.mu.Unlock()
	}
	return nil
}

func (c *masterData) loaded() error {
	var onceErr error

	c.cacheOnce.Do(func() {
		if err := c.ensureClient(); err != nil {
			onceErr = err
			return
		}

		const maxParallelism = 3
		var (
			provinces    map[uint32]*master_data.GetProvinceByIdRes
			districts    map[uint32]*master_data.GetDistrictByIdRes
			subDistricts map[uint32]*master_data.GetSubDistrictByIdRes
			wg           sync.WaitGroup
			errChan      = make(chan error, maxParallelism)
		)

		wg.Add(maxParallelism)
		go func() {
			defer wg.Done()
			data, err := c.fetchAllProvinces()
			if err == nil {
				provinces = data
			}
			errChan <- err
		}()

		go func() {
			defer wg.Done()
			data, err := c.fetchAllDistricts()
			if err == nil {
				districts = data
			}
			errChan <- err
		}()

		go func() {
			defer wg.Done()
			data, err := c.fetchAllSubDistricts()
			if err == nil {
				subDistricts = data
			}
			errChan <- err
		}()

		wg.Wait()
		close(errChan)

		for err := range errChan {
			if err != nil {
				onceErr = err
				return
			}
		}

		c.mu.Lock()
		c.provinces = provinces
		c.districts = districts
		c.subDistricts = subDistricts
		c.cacheErr = nil
		c.mu.Unlock()
	})

	if onceErr != nil {
		c.mu.Lock()
		c.cacheErr = onceErr
		c.mu.Unlock()
	}

	c.mu.RLock()
	err := c.cacheErr
	c.mu.RUnlock()

	return err
}

func (c *masterData) fetchAllProvinces() (map[uint32]*master_data.GetProvinceByIdRes, error) {
	stream, err := c.client.GetAllProvince(c.ctx, &master_data.GetAllProvinceReq{})
	if err != nil {
		return nil, err
	}

	res := make(map[uint32]*master_data.GetProvinceByIdRes)
	for {
		item, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if _, exists := res[uint32(item.Province.Id)]; !exists {
			res[uint32(item.Province.Id)] = item.Province
		}
	}

	return res, nil
}

func (c *masterData) fetchAllDistricts() (map[uint32]*master_data.GetDistrictByIdRes, error) {
	stream, err := c.client.GetAllDistrict(c.ctx, &master_data.GetAllDistrictReq{})
	if err != nil {
		return nil, err
	}

	res := make(map[uint32]*master_data.GetDistrictByIdRes)
	for {
		item, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if _, exists := res[uint32(item.District.Id)]; !exists {
			res[uint32(item.District.Id)] = item.District
		}
	}

	return res, nil
}

func (c *masterData) fetchAllSubDistricts() (map[uint32]*master_data.GetSubDistrictByIdRes, error) {
	stream, err := c.client.GetAllSubDistrict(c.ctx, &master_data.GetAllSubDistrictReq{})
	if err != nil {
		return nil, err
	}

	res := make(map[uint32]*master_data.GetSubDistrictByIdRes)
	for {
		item, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if _, exists := res[uint32(item.SubDistrict.SubDistrictId)]; !exists {
			res[uint32(item.SubDistrict.SubDistrictId)] = item.SubDistrict
		}
	}

	return res, nil
}

func (c *masterData) registerFiberRoute(cfg cacheOptions) {
	if cfg.fiberRouter == nil || cfg.fiberPath == "" {
		return
	}

	methods := cfg.methods
	if len(methods) == 0 {
		methods = []string{fiber.MethodPost}
	}

	handler := func(ctx *fiber.Ctx) error {
		if err := c.ReloadCache(); err != nil {
			return ctx.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
				"success": false,
				"message": err.Error(),
			})
		}

		return ctx.JSON(fiber.Map{
			"success": true,
			"message": "master data cache reloaded",
		})
	}

	for _, method := range methods {
		cfg.fiberRouter.Add(method, cfg.fiberPath, handler)
	}
}

func copyProvinceMap(in map[uint32]*master_data.GetProvinceByIdRes) map[uint32]*master_data.GetProvinceByIdRes {
	if in == nil {
		return nil
	}
	out := make(map[uint32]*master_data.GetProvinceByIdRes, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func copyDistrictMap(in map[uint32]*master_data.GetDistrictByIdRes) map[uint32]*master_data.GetDistrictByIdRes {
	if in == nil {
		return nil
	}
	out := make(map[uint32]*master_data.GetDistrictByIdRes, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func copySubDistrictMap(in map[uint32]*master_data.GetSubDistrictByIdRes) map[uint32]*master_data.GetSubDistrictByIdRes {
	if in == nil {
		return nil
	}
	out := make(map[uint32]*master_data.GetSubDistrictByIdRes, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
