#pragma once
// lsmforge: log-structured merge-tree storage engine (C++17, header-only).
// WAL (CRC32-framed) -> memtable (MVCC versions) -> SSTables (sparse index +
// bloom filter) -> size-tiered compaction. Snapshots read as-of a sequence.
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>
namespace lsmforge {
inline uint32_t crc32(const std::string& s){static uint32_t t[256];static bool init=[](){for(uint32_t i=0;i<256;i++){uint32_t c=i;for(int k=0;k<8;k++)c=c&1?0xEDB88320u^(c>>1):c>>1;t[i]=c;}return true;}();(void)init;uint32_t c=0xFFFFFFFFu;for(unsigned char ch:s)c=t[(c^ch)&0xFF]^(c>>8);return c^0xFFFFFFFFu;}
struct Version{uint64_t seq;std::optional<std::string> value;}; // nullopt=tombstone
struct Entry{std::string key;uint64_t seq;std::optional<std::string> value;};
inline void put_u32(std::string&s,uint32_t v){for(int i=0;i<4;i++)s.push_back(char(v>>(8*i)));}
inline void put_u64(std::string&s,uint64_t v){for(int i=0;i<8;i++)s.push_back(char(v>>(8*i)));}
inline uint32_t get_u32(const std::string&s,size_t&o){uint32_t v=0;for(int i=0;i<4;i++)v|=uint32_t((unsigned char)s[o++])<<(8*i);return v;}
inline uint64_t get_u64(const std::string&s,size_t&o){uint64_t v=0;for(int i=0;i<8;i++)v|=uint64_t((unsigned char)s[o++])<<(8*i);return v;}
inline std::string encode(const Entry&e){std::string s;put_u64(s,e.seq);s.push_back(e.value?1:0);put_u32(s,e.key.size());s+=e.key;put_u32(s,e.value?e.value->size():0);if(e.value)s+=*e.value;return s;}
inline Entry decode(const std::string&s,size_t&o){Entry e;e.seq=get_u64(s,o);bool has=s[o++];uint32_t kl=get_u32(s,o);e.key=s.substr(o,kl);o+=kl;uint32_t vl=get_u32(s,o);if(has)e.value=s.substr(o,vl);o+=vl;return e;}

struct Bloom{ // double-hashing bloom, ~10 bits/key
  std::vector<uint8_t> bits; size_t m=0; int k=7;
  Bloom()=default; explicit Bloom(size_t n){m=std::max<size_t>(64,n*10);bits.assign((m+7)/8,0);}
  static uint64_t h(const std::string&s,uint64_t seed){uint64_t x=1469598103934665603ull^seed;for(unsigned char c:s){x^=c;x*=1099511628211ull;}return x;}
  void add(const std::string&s){if(!m)return;uint64_t a=h(s,0),b=h(s,0x9e3779b97f4a7c15ull)|1;for(int i=0;i<k;i++){size_t p=(a+i*b)%m;bits[p/8]|=1<<(p%8);}}
  bool maybe(const std::string&s)const{if(!m)return true;uint64_t a=h(s,0),b=h(s,0x9e3779b97f4a7c15ull)|1;for(int i=0;i<k;i++){size_t p=(a+i*b)%m;if(!(bits[p/8]&(1<<(p%8))))return false;}return true;}
};

struct SSTable{
  std::string path; std::vector<Entry> entries; // loaded; index/bloom model disk layout
  std::vector<std::pair<std::string,size_t>> index; Bloom bloom;
  std::string min_key,max_key; uint64_t max_seq=0;
  void build_index(){bloom=Bloom(entries.size());for(size_t i=0;i<entries.size();i++){bloom.add(entries[i].key);if(i%16==0)index.emplace_back(entries[i].key,i);max_seq=std::max(max_seq,entries[i].seq);}if(!entries.empty()){min_key=entries.front().key;max_key=entries.back().key;}}
  // newest version of key with seq<=snap, if present in this table
  std::optional<Entry> lookup(const std::string&key,uint64_t snap)const{
    if(entries.empty()||key<min_key||key>max_key||!bloom.maybe(key))return std::nullopt;
    size_t lo=0; for(auto&[ik,off]:index){if(ik<=key)lo=off;else break;}
    std::optional<Entry> best;
    for(size_t i=lo;i<entries.size()&&entries[i].key<=key;i++)
      if(entries[i].key==key&&entries[i].seq<=snap&&(!best||entries[i].seq>best->seq))best=entries[i];
    return best;
  }
};

class DB{
 public:
  struct Options{size_t memtable_max_entries=1024; size_t compact_trigger=4; bool sync_wal=true;};
  struct Stats{uint64_t puts=0,gets=0,bloom_skips=0,flushes=0,compactions=0,wal_replayed=0,wal_torn=0;};
  explicit DB(std::string dir):DB(std::move(dir),Options{}){}
  DB(std::string dir,Options opt):dir_(std::move(dir)),opt_(opt){
    std::filesystem::create_directories(dir_);
    load_sstables(); replay_wal();
  }
  uint64_t put(const std::string&k,const std::string&v){return write(k,v);}
  uint64_t erase(const std::string&k){return write(k,std::nullopt);}
  uint64_t snapshot()const{return seq_;}
  std::optional<std::string> get(const std::string&k)const{return get_at(k,seq_);}
  std::optional<std::string> get_at(const std::string&k,uint64_t snap)const{
    stats_.gets++; std::optional<Entry> best;
    auto it=mem_.find(k);
    if(it!=mem_.end())for(auto&v:it->second)if(v.seq<=snap&&(!best||v.seq>best->seq))best=Entry{k,v.seq,v.value};
    for(auto&sst:ssts_){ // newest table first; still compare seq (compaction order)
      if(!sst.bloom.maybe(k)){stats_.bloom_skips++;continue;}
      auto r=sst.lookup(k,snap); if(r&&(!best||r->seq>best->seq))best=r;
    }
    if(!best)return std::nullopt; return best->value; // tombstone -> nullopt
  }
  std::vector<std::pair<std::string,std::string>> scan(const std::string&lo,const std::string&hi,uint64_t snap)const{
    std::map<std::string,Entry> merged;
    auto consider=[&](const Entry&e){if(e.key<lo||e.key>hi||e.seq>snap)return;auto it=merged.find(e.key);if(it==merged.end()||e.seq>it->second.seq)merged[e.key]=e;};
    for(auto&[k,vs]:mem_)for(auto&v:vs)consider({k,v.seq,v.value});
    for(auto&sst:ssts_)for(auto&e:sst.entries)consider(e);
    std::vector<std::pair<std::string,std::string>> out;
    for(auto&[k,e]:merged)if(e.value)out.emplace_back(k,*e.value);
    return out;
  }
  void flush(){
    if(mem_.empty())return;
    std::vector<Entry> es;
    for(auto&[k,vs]:mem_)for(auto&v:vs)es.push_back({k,v.seq,v.value});
    std::sort(es.begin(),es.end(),[](auto&a,auto&b){return a.key!=b.key?a.key<b.key:a.seq>b.seq;});
    write_sstable(es); mem_.clear(); mem_entries_=0; stats_.flushes++;
    std::filesystem::remove(wal_path()); // WAL fully captured by SSTable
    if(ssts_.size()>=opt_.compact_trigger)compact();
  }
  // Merge all SSTables: keep newest version per key; drop tombstones
  // (safe only because this merges every table -- no older copy remains).
  void compact(){
    if(ssts_.size()<2)return;
    std::map<std::string,Entry> newest;
    for(auto&sst:ssts_)for(auto&e:sst.entries){auto it=newest.find(e.key);if(it==newest.end()||e.seq>it->second.seq)newest[e.key]=e;}
    std::vector<Entry> es; for(auto&[k,e]:newest)if(e.value)es.push_back(e);
    for(auto&sst:ssts_)std::filesystem::remove(sst.path);
    ssts_.clear(); write_sstable(es); stats_.compactions++;
  }
  Stats stats()const{return stats_;}
  size_t sstable_count()const{return ssts_.size();}
 private:
  std::string dir_; Options opt_; uint64_t seq_=0; size_t mem_entries_=0; int next_file_=0;
  std::map<std::string,std::vector<Version>> mem_;
  std::vector<SSTable> ssts_; mutable Stats stats_;
  std::string wal_path()const{return dir_+"/wal.log";}
  uint64_t write(const std::string&k,std::optional<std::string>v){
    Entry e{k,++seq_,v};
    std::string payload=encode(e),frame; put_u32(frame,payload.size());put_u32(frame,crc32(payload));frame+=payload;
    std::ofstream wal(wal_path(),std::ios::binary|std::ios::app); wal<<frame; wal.flush();
    mem_[k].push_back({e.seq,v}); stats_.puts++;
    if(++mem_entries_>=opt_.memtable_max_entries)flush();
    return e.seq;
  }
  void write_sstable(std::vector<Entry> es){
    SSTable sst; sst.entries=std::move(es);
    sst.path=dir_+"/sst-"+std::to_string(next_file_++)+".sst";
    std::ofstream out(sst.path,std::ios::binary);
    std::string body; put_u32(body,sst.entries.size());
    for(auto&e:sst.entries)body+=encode(e);
    std::string frame; put_u32(frame,crc32(body)); out<<frame<<body;
    sst.build_index(); ssts_.push_back(std::move(sst));
  }
  void load_sstables(){
    std::vector<std::string> files;
    for(auto&de:std::filesystem::directory_iterator(dir_)){
      std::string p=de.path().string();
      if(p.size()>4&&p.substr(p.size()-4)==".sst")files.push_back(p);
    }
    std::sort(files.begin(),files.end());
    for(auto&p:files){
      std::ifstream in(p,std::ios::binary); std::string all((std::istreambuf_iterator<char>(in)),{});
      if(all.size()<8)throw std::runtime_error("corrupt sstable "+p);
      size_t o=0; uint32_t crc=get_u32(all,o);
      if(crc32(all.substr(4))!=crc)throw std::runtime_error("crc mismatch "+p);
      uint32_t n=get_u32(all,o); SSTable sst; sst.path=p;
      for(uint32_t i=0;i<n;i++){auto e=decode(all,o);seq_=std::max(seq_,e.seq);sst.entries.push_back(e);}
      // recover next_file_ past existing ids
      auto dash=p.rfind('-'),dot=p.rfind('.');
      next_file_=std::max(next_file_,std::stoi(p.substr(dash+1,dot-dash-1))+1);
      sst.build_index(); ssts_.push_back(std::move(sst));
    }
  }
  void replay_wal(){
    std::ifstream in(wal_path(),std::ios::binary); if(!in)return;
    std::string all((std::istreambuf_iterator<char>(in)),{});
    size_t o=0;
    while(o+8<=all.size()){
      size_t save=o; uint32_t len=get_u32(all,o),crc=get_u32(all,o);
      if(o+len>all.size()||crc32(all.substr(o,len))!=crc){stats_.wal_torn++;break;} // torn tail: stop
      size_t po=o; Entry e=decode(all,po); o=save+8+len;
      seq_=std::max(seq_,e.seq); mem_[e.key].push_back({e.seq,e.value});
      mem_entries_++; stats_.wal_replayed++;
    }
  }
};
} // namespace lsmforge
