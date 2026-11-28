package interest

import (
	"reflect"
	"testing"

	"github.com/williamsebastianliman/sandbox-networking/netcode/sim"
	"github.com/williamsebastianliman/sandbox-networking/netcode/world"
)

func TestRadiusInterestTransitionsWithHysteresis(t *testing.T) {
	m := NewManager(Config{Mode: ModeRadius, Radius: 10, Hysteresis: 2})
	o := Observer{Player: 1, World: 1}
	ents := []Entity{
		{ID: 1, World: 1, Owner: 1, Pos: world.Point{X: 1000}},
		{ID: 2, World: 1, Pos: world.Point{X: 5}},
		{ID: 3, World: 1, Pos: world.Point{X: 50}},
		{ID: 4, World: 2, Pos: world.Point{X: 1}},
	}
	up := m.Compute(o, ents, nil, nil)
	if !reflect.DeepEqual(up.Entered, []sim.EntityID{1, 2}) || len(up.Left) != 0 {
		t.Fatalf("first update = %+v", up)
	}
	ents[1].Pos.X = 11
	up = m.Compute(o, ents, nil, nil)
	if len(up.Left) != 0 || len(up.Entered) != 0 {
		t.Fatalf("hysteresis band should keep entity 2: %+v", up)
	}
	ents[1].Pos.X = 13
	up = m.Compute(o, ents, nil, nil)
	if !reflect.DeepEqual(up.Left, []sim.EntityID{2}) {
		t.Fatalf("entity 2 should leave: %+v", up)
	}
	ents[1].Pos.X = 11
	up = m.Compute(o, ents, nil, nil)
	if len(up.Entered) != 0 {
		t.Fatalf("re-entry must use base radius: %+v", up)
	}
	ents[2].Pos.X = 9
	up = m.Compute(o, ents, nil, nil)
	if !reflect.DeepEqual(up.Entered, []sim.EntityID{3}) {
		t.Fatalf("entity 3 should enter: %+v", up)
	}
	if m.Visible(1, 4) {
		t.Fatal("entity in another world visible")
	}
}

func TestEntityLimitKeepsNearestAndOwner(t *testing.T) {
	m := NewManager(Config{Mode: ModeRadius, Radius: 100, MaxEntities: 3})
	o := Observer{Player: 7, World: 1}
	var ents []Entity
	for i := 1; i <= 10; i++ {
		ents = append(ents, Entity{ID: sim.EntityID(i), World: 1, Pos: world.Point{X: float64(i)}})
	}
	ents = append(ents, Entity{ID: 99, World: 1, Owner: 7, Pos: world.Point{X: 90}})
	up := m.Compute(o, ents, nil, nil)
	if !reflect.DeepEqual(up.Visible, []sim.EntityID{1, 2, 99}) {
		t.Fatalf("visible = %v", up.Visible)
	}
}

func TestCustomRelevancyAndDisabledMode(t *testing.T) {
	m := NewManager(Config{Mode: ModeDisabled, Relevancy: func(o Observer, e Entity) Relevance {
		if e.ID == 2 {
			return RelevanceNever
		}
		return RelevanceDefault
	}})
	o := Observer{Player: 1, World: 1}
	ents := []Entity{{ID: 1, World: 1, Pos: world.Point{X: 1e9}}, {ID: 2, World: 1}, {ID: 3, World: 1}}
	up := m.Compute(o, ents, nil, nil)
	if !reflect.DeepEqual(up.Visible, []sim.EntityID{1, 3}) {
		t.Fatalf("visible = %v", up.Visible)
	}
}

func TestRegionInterestAndWorldSwitch(t *testing.T) {
	g := Grid{Size: 16, Dims: 2}
	m := NewManager(Config{Mode: ModeRegion, RegionRadius: 7, MaxRegions: 4})
	o := Observer{Player: 1, World: 1, Pos: world.Point{X: 8, Y: 8}}
	ents := []Entity{
		{ID: 1, World: 1, Pos: world.Point{X: 10, Y: 10}},
		{ID: 2, World: 1, Pos: world.Point{X: 100, Y: 100}},
	}
	up := m.Compute(o, ents, g, nil)
	if len(up.Regions) != 1 || up.Regions[0] != GridRegionID(0, 0, 0) {
		t.Fatalf("regions = %v", up.Regions)
	}
	if !reflect.DeepEqual(up.Visible, []sim.EntityID{1}) {
		t.Fatalf("visible = %v", up.Visible)
	}
	o.Pos = world.Point{X: 16, Y: 16}
	up = m.Compute(o, ents, g, nil)
	if len(up.Regions) != 4 || len(up.RegionsAdded) != 3 {
		t.Fatalf("corner regions = %v added %v", up.Regions, up.RegionsAdded)
	}
	o.World = 2
	up = m.Compute(o, ents, g, nil)
	if !reflect.DeepEqual(up.Left, []sim.EntityID{1}) || len(up.RegionsRemoved) != 4 {
		t.Fatalf("world switch = %+v", up)
	}
	up = m.Remove(1)
	if len(up.RegionsRemoved) != 4 {
		t.Fatalf("remove = %+v", up)
	}
}

func TestWholeWorldReplication(t *testing.T) {
	m := NewManager(Config{Mode: ModeDisabled})
	up := m.Compute(Observer{Player: 1, World: 1}, nil, nil, []sim.RegionID{3, 1, 2})
	if !reflect.DeepEqual(up.Regions, []sim.RegionID{1, 2, 3}) {
		t.Fatalf("regions = %v", up.Regions)
	}
}

func TestGridPacking(t *testing.T) {
	for _, c := range [][3]int64{{0, 0, 0}, {-1, 2, -3}, {1 << 19, -(1 << 20), 5}} {
		x, y, z := GridCell(GridRegionID(c[0], c[1], c[2]))
		if x != c[0] || y != c[1] || z != c[2] {
			t.Fatalf("round trip %v -> %d,%d,%d", c, x, y, z)
		}
	}
	g := Grid{Size: 10, Dims: 3}
	if g.RegionOf(world.Point{X: -0.5, Y: 15, Z: 99}) != GridRegionID(-1, 1, 9) {
		t.Fatal("RegionOf with negative coordinates")
	}
	near := g.RegionsNear(world.Point{X: 5, Y: 5, Z: 5}, 1)
	if len(near) != 1 {
		t.Fatalf("near = %v", near)
	}
}
