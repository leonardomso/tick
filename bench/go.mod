module github.com/leonardomso/tick/bench

go 1.27

require (
	github.com/alitto/pond/v2 v2.7.3
	github.com/leonardomso/tick v0.0.0
	github.com/sourcegraph/conc v0.3.1-0.20240121214520-5f936abd7ae8
	golang.org/x/sync v0.25.0
)

replace github.com/leonardomso/tick => ../
