#include "lsmforge/lsm.hpp"
#include <cassert>
#include <filesystem>
#include <fstream>
#include <iostream>
using namespace lsmforge;
static std::string tmp(const char*n){std::string d=std::string("/tmp/lsmforge-")+n;std::filesystem::remove_all(d);return d;}
int main(){
  // basic + MVCC snapshot + tombstone
  { DB db(tmp("a"),{4,100}); db.put("k","v1"); auto s=db.snapshot();
    db.put("k","v2"); assert(db.get("k")=="v2"); assert(db.get_at("k",s)=="v1");
    db.erase("k"); assert(!db.get("k")); assert(db.get_at("k",s)=="v1"); }
  // flush + reopen + WAL replay
  { std::string d=tmp("b"); { DB db(d,{3,100}); for(int i=0;i<10;i++)db.put("key"+std::to_string(i),"val"+std::to_string(i)); db.put("unflushed","yes"); }
    DB db(d,{3,100}); assert(db.get("key7")=="val7"); assert(db.get("unflushed")=="yes");
    assert(db.stats().wal_replayed>=1); }
  // torn WAL tail ignored, prior records survive
  { std::string d=tmp("c"); { DB db(d,{1000,100}); db.put("a","1"); }
    std::ofstream(d+"/wal.log",std::ios::binary|std::ios::app)<<"garbage-tail";
    DB db(d,{1000,100}); assert(db.get("a")=="1"); assert(db.stats().wal_torn==1); }
  // overwrite across SSTables: newest seq wins; compaction drops tombstones
  { DB db(tmp("d"),{2,100}); db.put("x","old"); db.put("y","keep"); db.flush();
    db.put("x","new"); db.erase("y"); db.flush(); assert(db.sstable_count()==2);
    assert(db.get("x")=="new"); assert(!db.get("y"));
    db.compact(); assert(db.sstable_count()==1); assert(db.get("x")=="new"); assert(!db.get("y")); }
  // scan merges memtable+SSTables, sorted, tombstones excluded
  { DB db(tmp("e"),{3,100}); db.put("a","1");db.put("c","3");db.put("b","2");db.flush();
    db.put("b","2b");db.erase("a"); auto r=db.scan("a","z",db.snapshot());
    assert(r.size()==2&&r[0]==std::make_pair(std::string("b"),std::string("2b"))&&r[1].first=="c"); }
  // bloom: absent keys mostly skipped, present keys never false-negative
  { DB db(tmp("f"),{100000,100}); for(int i=0;i<5000;i++)db.put("present-"+std::to_string(i),"v");
    db.flush(); for(int i=0;i<5000;i++)assert(db.get("present-"+std::to_string(i)));
    uint64_t before=db.stats().bloom_skips;
    for(int i=0;i<5000;i++)assert(!db.get("absent-"+std::to_string(i)));
    double skip_rate=double(db.stats().bloom_skips-before)/5000;
    std::cout<<"bloom skip rate absent: "<<skip_rate<<"\n"; assert(skip_rate>0.95); }
  std::cout<<"all tests pass\n";
}
