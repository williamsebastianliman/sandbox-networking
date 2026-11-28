// Package platformer is a reference 2D sandbox movement game used by the
// sandbox-netcode examples and integration tests. It is game code, not part
// of the framework: it shows how a game supplies its own state, input,
// deterministic simulation, collision against mutable world regions, codecs
// and an interaction handler.
//
// The world is divided into square regions of RegionSize tiles. Each region
// holds solid tiles; patches set or clear one tile. Players are axis-aligned
// boxes that walk, fall under gravity, jump and collide with solid tiles and
// with the floor at y = 0.
package platformer

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/williamsebastianliman/sandbox-networking/netcode/interaction"
	"github.com/williamsebastianliman/sandbox-networking/netcode/interest"
	"github.com/williamsebastianliman/sandbox-networking/netcode/mathx"
	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/world"
)

// Game constants.
const (
	// RegionSize is the side of a region in tiles.
	RegionSize = 16
	// Speed is the horizontal walking speed in tiles per second.
	Speed = 6.0
	// Gravity is the downward acceleration in tiles per second squared.
	Gravity = 30.0
	// JumpSpeed is the initial upward speed of a jump.
	JumpSpeed = 12.0
	// HalfWidth is half of the player box width.
	HalfWidth = 0.4
	// Height is the player box height.
	Height = 1.8
	// EventJump is the event kind of a jump.
	EventJump uint16 = 1
	// EffectJump is the effect kind emitted when a jump starts.
	EffectJump uint16 = 1
)

// State is the replicated player state.
type State struct {
	// X is the horizontal position of the box centre.
	X float64
	// Y is the vertical position of the box bottom.
	Y float64
	// VX is the horizontal velocity.
	VX float64
	// VY is the vertical velocity.
	VY float64
	// OnGround reports that the player stands on a surface.
	OnGround bool
	// Jumps counts executed jump events.
	Jumps uint32
}

// Input is the continuous player input.
type Input struct {
	// Move is the walking direction: -1, 0 or 1.
	Move int8
}

// Grid is the region partitioner of the game.
var Grid = interest.Grid{Size: RegionSize, Dims: 2}

// Sim is the deterministic player simulation shared by server and client.
type Sim struct{}

// Step advances state by one tick using in and events, colliding with the
// world regions visible through ctx.
func (Sim) Step(ctx *sim.Context, s State, in Input, events []sim.Event) State {
	dt := ctx.DT
	move := float64(in.Move)
	if move > 1 {
		move = 1
	} else if move < -1 {
		move = -1
	}
	s.VX = move * Speed
	for _, ev := range events {
		if ev.Kind != EventJump {
			continue
		}
		s.Jumps++
		if s.OnGround {
			s.VY = JumpSpeed
			s.OnGround = false
			ctx.Emit(EffectJump, nil)
		}
	}
	s.VY -= Gravity * dt
	view := world.ViewOf(ctx)
	nx := s.X + s.VX*dt
	if blocked(view, nx, s.Y) {
		nx = s.X
		s.VX = 0
	}
	s.X = nx
	ny := s.Y + s.VY*dt
	s.OnGround = false
	if s.VY <= 0 {
		if ny <= 0 {
			ny, s.VY, s.OnGround = 0, 0, true
		} else if blocked(view, s.X, ny) {
			top := math.Floor(ny) + 1
			if !blocked(view, s.X, top) {
				ny = top
			} else {
				ny = s.Y
			}
			s.VY, s.OnGround = 0, true
		}
	} else if blocked(view, s.X, ny) {
		ny, s.VY = s.Y, 0
	}
	s.Y = ny
	return s
}

// blocked reports whether the player box at (x, y) overlaps a solid tile.
func blocked(v *world.View, x, y float64) bool {
	if v == nil {
		return false
	}
	x0, x1 := int64(math.Floor(x-HalfWidth)), int64(math.Floor(x+HalfWidth-1e-9))
	y0, y1 := int64(math.Floor(y)), int64(math.Floor(y+Height-1e-9))
	for tx := x0; tx <= x1; tx++ {
		for ty := y0; ty <= y1; ty++ {
			if Solid(v, tx, ty) {
				return true
			}
		}
	}
	return false
}

// Solid reports whether tile (tx, ty) is solid in view v.
func Solid(v *world.View, tx, ty int64) bool {
	if ty < 0 {
		return true
	}
	id, idx := TileAddress(tx, ty)
	r, _ := v.Region(id).(*Tiles)
	if r == nil {
		return false
	}
	return r.Cells[idx] != 0
}

// TileAddress returns the region and in-region index of tile (tx, ty).
func TileAddress(tx, ty int64) (sim.RegionID, uint16) {
	rx, ry := floorDiv(tx, RegionSize), floorDiv(ty, RegionSize)
	lx, ly := tx-rx*RegionSize, ty-ry*RegionSize
	return interest.GridRegionID(rx, ry, 0), uint16(ly*RegionSize + lx)
}

// floorDiv returns a divided by b rounded towards negative infinity.
func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

// Position returns the visual position of s.
func Position(s State) mathx.Vec3 { return mathx.Vec3{X: s.X, Y: s.Y} }

// Point returns the interest position of s.
func Point(s State) world.Point { return world.Point{X: s.X, Y: s.Y} }

// Interpolate blends two states for remote presentation; Jumps is discrete.
func Interpolate(a, b State, alpha float64) State {
	return State{
		X: a.X + (b.X-a.X)*alpha, Y: a.Y + (b.Y-a.Y)*alpha,
		VX: a.VX + (b.VX-a.VX)*alpha, VY: a.VY + (b.VY-a.VY)*alpha,
		OnGround: b.OnGround && alpha >= 0.5 || a.OnGround && alpha < 0.5,
		Jumps:    pick(a.Jumps, b.Jumps, alpha),
	}
}

// pick returns a when alpha < 1 and b otherwise.
func pick(a, b uint32, alpha float64) uint32 {
	if alpha < 1 {
		return a
	}
	return b
}

// Extrapolate predicts a remote state ahead ticks past the newest snapshot
// using its velocity, ignoring gravity and collisions.
func Extrapolate(last State, aheadSeconds float64) State {
	last.X += last.VX * aheadSeconds
	return last
}

// Error returns the positional prediction error between two states, plus a
// large penalty when their executed jump counts differ.
func Error(a, b State) float64 {
	d := math.Hypot(a.X-b.X, a.Y-b.Y) + math.Hypot(a.VX-b.VX, a.VY-b.VY)*0.01
	if a.Jumps != b.Jumps || a.OnGround != b.OnGround {
		d += 1
	}
	return d
}

// StateCodec encodes State in 37 bytes.
type StateCodec struct{}

// Append appends the encoding of s to dst.
func (StateCodec) Append(dst []byte, s State) ([]byte, error) {
	for _, f := range []float64{s.X, s.Y, s.VX, s.VY} {
		dst = binary.BigEndian.AppendUint64(dst, math.Float64bits(f))
	}
	g := byte(0)
	if s.OnGround {
		g = 1
	}
	dst = append(dst, g)
	return binary.BigEndian.AppendUint32(dst, s.Jumps), nil
}

// Decode parses an encoded state.
func (StateCodec) Decode(b []byte) (State, error) {
	if len(b) != 37 || b[32] > 1 {
		return State{}, errors.New("platformer: bad state")
	}
	var f [4]float64
	for i := range f {
		f[i] = math.Float64frombits(binary.BigEndian.Uint64(b[i*8:]))
		if math.IsNaN(f[i]) || math.IsInf(f[i], 0) {
			return State{}, errors.New("platformer: non-finite state")
		}
	}
	return State{X: f[0], Y: f[1], VX: f[2], VY: f[3], OnGround: b[32] == 1, Jumps: binary.BigEndian.Uint32(b[33:])}, nil
}

// InputCodec encodes Input in one byte.
type InputCodec struct{}

// Append appends the encoding of in to dst.
func (InputCodec) Append(dst []byte, in Input) ([]byte, error) {
	return append(dst, byte(in.Move)), nil
}

// Decode parses an encoded input, rejecting out-of-range directions.
func (InputCodec) Decode(b []byte) (Input, error) {
	if len(b) != 1 {
		return Input{}, errors.New("platformer: bad input")
	}
	m := int8(b[0])
	if m < -1 || m > 1 {
		return Input{}, errors.New("platformer: bad move")
	}
	return Input{Move: m}, nil
}

// Tiles is a region of RegionSize x RegionSize tiles; a non-zero cell is a
// solid block of that kind.
type Tiles struct {
	// Cells maps in-region index to block kind.
	Cells map[uint16]uint8
}

// NewTiles returns an empty region.
func NewTiles() *Tiles { return &Tiles{Cells: map[uint16]uint8{}} }

// SetPatch encodes a patch that sets cell idx to kind; kind 0 clears it.
func SetPatch(idx uint16, kind uint8) []byte { return []byte{byte(idx >> 8), byte(idx), kind} }

// ApplyPatch applies a set-tile patch, leaving the region unchanged on error.
func (t *Tiles) ApplyPatch(p []byte) error {
	if len(p) != 3 {
		return errors.New("platformer: bad patch")
	}
	idx := binary.BigEndian.Uint16(p)
	if idx >= RegionSize*RegionSize {
		return errors.New("platformer: tile index out of range")
	}
	if p[2] == 0 {
		delete(t.Cells, idx)
	} else {
		t.Cells[idx] = p[2]
	}
	return nil
}

// Clone returns a deep copy.
func (t *Tiles) Clone() world.Region {
	n := NewTiles()
	for k, v := range t.Cells {
		n.Cells[k] = v
	}
	return n
}

// MarshalBinary encodes the solid cells in index order.
func (t *Tiles) MarshalBinary() ([]byte, error) {
	keys := make([]int, 0, len(t.Cells))
	for k := range t.Cells {
		keys = append(keys, int(k))
	}
	sort.Ints(keys)
	out := make([]byte, 0, 3*len(keys))
	for _, k := range keys {
		out = append(out, SetPatch(uint16(k), t.Cells[uint16(k)])...)
	}
	return out, nil
}

// DecodeTiles is the RegionFactory of the game.
func DecodeTiles(_ sim.WorldID, _ sim.RegionID, data []byte) (world.Region, error) {
	if len(data)%3 != 0 {
		return nil, errors.New("platformer: bad region")
	}
	t := NewTiles()
	for i := 0; i < len(data); i += 3 {
		if data[i+2] == 0 {
			return nil, errors.New("platformer: empty cell in region encoding")
		}
		if err := t.ApplyPatch(data[i : i+3]); err != nil {
			return nil, err
		}
	}
	return t, nil
}

// NewWorld returns a world of width x height regions starting at the origin
// with the given solid tiles.
func NewWorld(id sim.WorldID, width, height int64, solid [][2]int64) (*world.World, error) {
	w, err := world.New(world.Config{ID: id, Name: fmt.Sprintf("world-%d", id), Factory: DecodeTiles, Partition: Grid})
	if err != nil {
		return nil, err
	}
	for rx := int64(0); rx < width; rx++ {
		for ry := int64(0); ry < height; ry++ {
			if err := w.AddRegion(interest.GridRegionID(rx, ry, 0), NewTiles()); err != nil {
				return nil, err
			}
		}
	}
	for _, s := range solid {
		id, idx := TileAddress(s[0], s[1])
		r, _, ok := w.Region(id)
		if !ok {
			return nil, fmt.Errorf("platformer: tile %v outside world", s)
		}
		if err := r.ApplyPatch(SetPatch(idx, 1)); err != nil {
			return nil, err
		}
	}
	return w, nil
}

// BreakRequest encodes a request to break the tile at (tx, ty).
func BreakRequest(tx, ty int64) []byte {
	b := binary.BigEndian.AppendUint64(nil, uint64(tx))
	return binary.BigEndian.AppendUint64(b, uint64(ty))
}

// PlaceRequest encodes a request to place a block at (tx, ty).
func PlaceRequest(tx, ty int64) []byte { return BreakRequest(tx, ty) }

// decodeTile parses a tile coordinate request.
func decodeTile(b []byte) (int64, int64, error) {
	if len(b) != 16 {
		return 0, 0, interaction.Reject("malformed tile request")
	}
	return int64(binary.BigEndian.Uint64(b)), int64(binary.BigEndian.Uint64(b[8:])), nil
}

// BreakHandler removes a solid tile and grants one block item atomically.
func BreakHandler(c *interaction.Context) ([]byte, error) {
	tx, ty, err := decodeTile(c.Request.Data)
	if err != nil {
		return nil, err
	}
	id, idx := TileAddress(tx, ty)
	r, _ := c.Region(id).(*Tiles)
	if r == nil || r.Cells[idx] == 0 {
		return nil, interaction.Reject("no block at %d,%d", tx, ty)
	}
	owner := fmt.Sprint(c.Request.Player)
	inv, err := c.Inventory(owner)
	if err != nil {
		return nil, err
	}
	if err := inv.Add("block", 1); err != nil {
		return nil, err
	}
	if err := c.SaveInventory(owner, inv); err != nil {
		return nil, err
	}
	if err := c.PatchRegion(id, SetPatch(idx, 0)); err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(nil, uint64(inv.Count("block"))), nil
}

// PlaceHandler consumes one block item and places a solid tile atomically.
func PlaceHandler(c *interaction.Context) ([]byte, error) {
	tx, ty, err := decodeTile(c.Request.Data)
	if err != nil {
		return nil, err
	}
	if ty < 0 {
		return nil, interaction.Reject("cannot place below the floor")
	}
	id, idx := TileAddress(tx, ty)
	r, _ := c.Region(id).(*Tiles)
	if r == nil {
		return nil, interaction.Reject("outside the world")
	}
	if r.Cells[idx] != 0 {
		return nil, interaction.Reject("tile occupied")
	}
	owner := fmt.Sprint(c.Request.Player)
	inv, err := c.Inventory(owner)
	if err != nil {
		return nil, err
	}
	if err := inv.Add("block", -1); err != nil {
		return nil, interaction.Reject("no blocks in inventory")
	}
	if err := c.SaveInventory(owner, inv); err != nil {
		return nil, err
	}
	if err := c.PatchRegion(id, SetPatch(idx, 1)); err != nil {
		return nil, err
	}
	return binary.BigEndian.AppendUint64(nil, uint64(inv.Count("block"))), nil
}
