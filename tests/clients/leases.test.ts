import { expect, test } from "bun:test";

import { leases } from "./client";
import { parse, stringify } from "./json0";
import { vectors } from "./vectors";

test("leases name their Flow, and say the same strength once",()=>{
  const {valid}=vectors<{valid:{flow:string;min:number[];max:number[];written:string[]}[]}>("leases");
  for(const {flow,min,max,written} of valid){
    const given=leases(flow,new Uint8Array(min),new Uint8Array(max));
    expect(JSON.parse(stringify(given))).toEqual(written);
    expect(parse<typeof given>(JSON.stringify(written))).toEqual(given);
  }
});
