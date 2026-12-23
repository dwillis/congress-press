const assert = require("node:assert/strict");
const test = require("node:test");
const {aggregateTrends, parsePhrases, trendValue, trendCSV} = require("../docs/trends.js");

const senate = ["A000001","D","MD","S"];
const series = [
  [
    {month:"2025-01",counts:[[...senate,5],["B","D","VA","S",7],["C","R","MD","S",2],["D","D","MD","H",3]]},
    {month:"2025-02",counts:[[...senate,3]]},
    {month:"2025-04",counts:[[...senate,2]]}
  ],
  [
    {month:"2025-01",counts:[[...senate,1],["B","D","VA","S",4],["C","R","MD","S",1],["D","D","MD","H",1]]},
    {month:"2025-02",counts:[[...senate,2]]}
  ],
  []
];
const filters = {from:2025,to:2025,state:"MD",party:"D",chamber:"S",interval:"quarter"};

test("counts distinct offices across months and applies every filter to the denominator", () => {
  const rows = aggregateTrends(series, filters);
  assert.equal(rows.length,2);
  assert.equal(rows[0].label,"2025 Q1");
  assert.equal(rows[0].base,8);
  assert.deepEqual(rows[0].counts,[3,0]);
  assert.equal(trendValue(rows[0],0,"share"),37.5);
  assert.equal(trendValue(rows[0],0,"members"),1);
  assert.equal(trendValue(rows[1],0,"count"),0);
});

test("does not turn a gap in coverage into a zero", () => {
  const rows = aggregateTrends(series,{...filters,interval:"month"});
  assert.equal(rows.length,4);
  assert.equal(trendValue(rows[2],0,"share"),null);
  assert.equal(trendValue(rows[3],0,"share"),0);
});

test("annual comparisons work without filters", () => {
  const [row] = aggregateTrends(series,{from:2025,to:2025,interval:"year"});
  assert.equal(row.base,22);
  assert.deepEqual(row.counts,[9,0]);
  assert.deepEqual(row.members,[4,0]);
});

test("a month split across search pages counts each member once", () => {
  const page = n => ({month:"2025-01", counts:[[...senate,n]]});
  const [row] = aggregateTrends([[page(4),page(6)],[page(1),page(2)]],filters);
  assert.equal(row.base,10);
  assert.deepEqual(row.members,[1]);
  assert.equal(trendValue(row,0,"share"),30);
});

test("CSV includes filters and all metrics, escapes phrases and leaves gaps blank", () => {
  const rows = aggregateTrends(series,{...filters,interval:"month"});
  const csv = trendCSV(rows,["Medicaid",'=A"1'],filters).split("\r\n");
  assert.equal(csv.length,9);
  assert.equal(csv[1],'"2025-01","D","S","MD","Medicaid","5","1","20.000000","1"');
  assert.ok(csv[2].includes(`"'=A""1"`));
  assert.equal(csv[5],'"2025-03","D","S","MD","Medicaid","0","","",""');
});

test("normalizes repeated phrases and rejects invalid input", () => {
  assert.deepEqual(parsePhrases("Jobs, climate    change, JOBS, "),["JOBS","climate change"]);
  for (const text of ["", "!, ?", "1,2,3,4,5,6", "x".repeat(101)]) {
    assert.throws(() => parsePhrases(text));
  }
});
