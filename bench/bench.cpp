#include "lsmforge/lsm.hpp"
#include <chrono>
#include <filesystem>
#include <iostream>
#include <random>
using namespace lsmforge; using clk=std::chrono::steady_clock;
static double secs(clk::time_point a,clk::time_point b){return std::chrono::duration<double>(b-a).count();}
int main(int argc,char**argv){
  int n=argc>1?std::stoi(argv[1]):200000;
  std::string d="/tmp/lsmforge-bench"; std::filesystem::remove_all(d);
  DB db(d,{8192,4});
  auto t0=clk::now();
  for(int i=0;i<n;i++)db.put("key-"+std::to_string(i),std::string(100,'x'));
  auto t1=clk::now();
  std::mt19937 rng(7); long hits=0;
  for(int i=0;i<n;i++)if(db.get("key-"+std::to_string(rng()%n)))hits++;
  auto t2=clk::now(); long miss=0;
  for(int i=0;i<n;i++)if(!db.get("absent-"+std::to_string(rng()%n)))miss++;
  auto t3=clk::now();
  std::cout<<"puts "<<n<<" "<<n/secs(t0,t1)<<" ops/s\n";
  std::cout<<"point gets (hit="<<hits<<") "<<n/secs(t1,t2)<<" ops/s\n";
  std::cout<<"point gets absent (miss="<<miss<<", bloom_skips="<<db.stats().bloom_skips<<") "<<n/secs(t2,t3)<<" ops/s\n";
  std::cout<<"sstables="<<db.sstable_count()<<" flushes="<<db.stats().flushes<<" compactions="<<db.stats().compactions<<"\n";
}
