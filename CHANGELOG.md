# Changelog

## [0.2.0](https://github.com/leonardomso/tick/compare/v0.1.0...v0.2.0) (2026-12-13)


### ⚠ BREAKING CHANGES

* name each setting, and refuse a time without a unit
* give the body of Run and RunAll the context of the group

### Features

* give the body of Run and RunAll the context of the group ([8f54039](https://github.com/leonardomso/tick/commit/8f5403979052d03108abe0cdb36af37c1103b939))
* name each setting, and refuse a time without a unit ([9fddaa5](https://github.com/leonardomso/tick/commit/9fddaa5ab7e78756be850007798d56ec883330d9))
* **pool:** report an error that nobody read ([a7f0374](https://github.com/leonardomso/tick/commit/a7f0374fcc90cf6f65579187ff189e05350bbe84))


### Bug Fixes

* **pool:** hold no goroutine while there is no work ([a3f9508](https://github.com/leonardomso/tick/commit/a3f95082582d41131fe35e14fb8721ec6e95f78c))


### Performance Improvements

* make Map as fast with a hook that sees no tasks as without one ([6f74b4c](https://github.com/leonardomso/tick/commit/6f74b4cb1629bd67916478c4ef5ac6bd8d9a14ca))

## 0.1.0 (2026-12-13)


### Features

* publish the first version ([c921bd9](https://github.com/leonardomso/tick/commit/c921bd942be44fe88b2ea7629fa5b8bc7db5ce5a))
