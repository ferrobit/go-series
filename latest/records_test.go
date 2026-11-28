package latest

type testDatetime int64
type testDouble float64
type testInt int32
type testLong int64

type testTime struct {
	value uint64
}

type testPrice struct {
	Ask testDouble
	Bid testDouble
}

type testTick struct {
	Time  testTime
	Price testPrice
}

type testMqlRate struct {
	Time    testDatetime
	Open    testDouble
	High    testDouble
	Low     testDouble
	Close   testDouble
	TickVol testLong
	Spread  testInt
	Vol     testLong
}

func testNewTime(microsecond, flags uint64) testTime {
	return testTime{value: microsecond | flags}
}

func (self testTime) Microsecond() uint64 {
	return self.value
}
