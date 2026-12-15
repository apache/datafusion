/* Walkthrough of apache/datafusion#27928: keep sort-merge join pairs as runs,
   filter outer join pairs first, drop unused buffered columns. Built at head
   8498c3357b; the status steps quote the discussion as of 2026-12-09.
   The engine (template/index.html) provides: esc, ic, svg, graph, node, edge, FIG,
   benchBars, and D (data.json). This file defines META, FIG.*, SEL, S, CH and CHN. */
const META={
 intro:{h1:'Sort-merge join: pairs as runs',parts:['pairs stay runs','the freeze picks a shape','outer joins filter first','fewer buffered columns'],
   text:'By comphead. It makes the sort-merge join much faster on selective filters.'},
 outro:{h1:'Your turn',sub:'Open the reviewers\u2019 latest comments with the button on the left. Every quote links to its comment on GitHub.'},
 duo:{example:'algo',flow:'today',label:'DataFusion on main'},
};
/* generic sort-merge join on a tiny example; st = step 0..6 */
FIG.algo=(st)=>{const L=[['a',1],['b',3],['c',3],['d',5]],R=[['p',2],['q',3],['r',3],['s',4],['t',6]];
 const lc=[null,0,1,1,2,3,null][st],rc=[null,0,0,1,1,3,null][st];const grp=st>=3&&st<=4;
 const lMiss={0:st>=1&&st!==1?1:0,3:st>=5?1:0},rMiss={0:st>=2&&st!==2?1:0,3:st>=5?1:0,4:st>=5?1:0};
 const out=[['b','q'],['b','r'],['c','q'],['c','r']].slice(0,st<3?0:st===3?2:4);
 const cell=(x,y,name,key,cls)=>`<g${/fade/.test(cls)?' opacity=".3"':''}><rect class="cell ${(cls||'').replace('fade','')}" x="${x}" y="${y}" width="120" height="32" rx="5"/><text class="tm" x="${x+14}" y="${y+21}">${name}</text><text class="tm" x="${x+106}" y="${y+21}" text-anchor="end">key ${key}</text></g>`;
 let h=`<text class="t1" x="70" y="30">left table</text><text class="t1" x="320" y="30">right table</text><text class="t1" x="590" y="30">output</text><text class="t2" x="70" y="48">sorted by key</text><text class="t2" x="320" y="48">sorted by key</text>`;
 let lt='',rt='',lcur='',rcur='';
 L.forEach(([n,k],i)=>{const y=64+i*44;lt+=cell(70,y,n,k,(i===lc?'keep':'')+(lMiss[i]?' fade':''));if(i===lc)lcur=`<path class="ed acc" d="M40,${y+16} L64,${y+16}" marker-end="url(#ar)"/>`});
 R.forEach(([n,k],i)=>{const y=64+i*44;const inG=grp&&(i===1||i===2);rt+=cell(320,y,n,k,(i===rc&&!grp?'keep':inG?'ok':'')+(rMiss[i]?' fade':''));if(i===rc&&!grp)rcur=`<path class="ed acc" d="M290,${y+16} L314,${y+16}" marker-end="url(#ar)"/>`});
 h+=`<g data-id="ltab">${lt}</g><g data-id="rtab">${rt}</g><g data-id="lcur">${lcur}</g><g data-id="rcur">${rcur}</g>`;
 if(grp)h+=`<g data-id="grp"><path class="ed acc" d="M448,108 L458,108 L458,184 L448,184" /><text class="el" x="466" y="140">group</text><text class="el" x="466" y="156">key 3</text></g><g data-id="rcur"><path class="ed acc" d="M290,124 L314,124" marker-end="url(#ar)"/></g>`;
 if(lc!=null&&rc!=null&&!grp&&st<5){const ly=64+lc*44+16,ry=64+rc*44+16;h+=`<g data-id="cmpl"><path class="ed" stroke-dasharray="3 3" d="M190,${ly} L320,${ry}"/></g>`}
 h+=`<g data-id="out">`+out.map(([a,b],i)=>{const y=64+i*44;return `<rect class="cell ok" x="590" y="${y}" width="150" height="32" rx="5"/><text class="tm" x="604" y="${y+21}">${a} × ${b}</text><text class="tm" x="728" y="${y+21}" text-anchor="end">key 3</text>`}).join('')+`</g>`;
 if(st>=5)h+=`<g data-id="miss"><text class="t2" x="70" y="300">faded rows found no partner: an inner join drops them,</text><text class="t2" x="70" y="318">an outer join outputs them with NULLs on the other side</text></g>`;
 if(st===6)h+=`<text class="t1" x="70" y="356" style="fill:var(--acc)">streamed: one row at a time</text><text class="t1" x="320" y="356" style="fill:var(--acc)">buffered: one key group at a time</text>`;
 return svg(780,st===6?372:st>=5?330:296,h,'Sort-merge join on a small example, step '+st)};
/* what each box of the "today" diagram means, where it shows in the example, and its code */
const SEL={
 sin:{m:'The left table, sorted by key.',st:1,f:['ltab'],code:[{"k": "base_materializing_stream:StreamedBatch", "hi": ["pub batch: RecordBatch", 3]}, {"k": "base_materializing_stream:load_next_streamed_batch", "hi": ["self.streamed_batch =", 2]}]},
 scur:{m:'The left cursor. It moves one row at a time.',st:1,f:['ltab','lcur'],code:[{"k": "base_materializing_stream:try_advance_streamed_row", "hi": ["self.streamed_batch.idx += 1", 1]}]},
 bin:{m:'The right table, sorted by key.',st:1,f:['rtab'],code:[{"k": "base_materializing_stream:BufferedData", "hi": ["pub batches: VecDeque", 1]}, {"k": "base_materializing_stream:BufferedBatch", "hi": ["pub range: Range", 1]}]},
 bgrp:{m:'Every right row with the current key, kept in memory so each matching left row can reuse it.',st:4,f:['rtab','grp','rcur'],code:[{"k": "base_materializing_stream:BufferedData", "hi": ["pub batches: VecDeque", 1]}, {"k": "base_materializing_stream:advance_buffered_group", "hi": ["if self.buffered_data.batches.is_empty()", 15]}]},
 cmp:{m:'Compares the keys under the two cursors.',st:1,f:['lcur','rcur','cmpl'],code:[{"k": "base_materializing_stream:compare_streamed_buffered", "hi": ["Ok(self.streamed_buffered_cmp", 4]}]},
 less:{m:'The left key is smaller (a, key 1), so that row has no partner. An outer join outputs it with NULLs.',st:1,f:['lcur','rcur','cmpl'],code:[{"k": "base_materializing_stream:null_join_streamed_row", "hi": ["self.streamed_batch", 2]}]},
 eq:{m:'The keys are equal, so the left row is paired with the whole group.',st:3,f:['ltab','lcur','rtab','grp','out'],code:[{"k": "base_materializing_stream:pair_streamed_row_with_group", "hi": ["while !self.buffered_data.scanning_finished() && room > 0", 12]}]},
 gt:{m:'The right key is smaller (p, key 2), so the right side moves to its next group.',st:2,f:['lcur','rcur','cmpl'],code:[{"k": "base_materializing_stream:null_join_buffered_group", "hi": ["if self.join_type == JoinType::Full && !self.buffered_group_matched", 9]}, {"k": "base_materializing_stream:advance_buffered_group", "hi": ["self.extend_buffered_group().await", 1]}]},
 rec:{m:'Each pair is noted as two row numbers. Nothing is built yet.',st:4,f:['out'],code:[{"k": "base_materializing_stream:StreamedBatch::append_output_pairs", "hi": ["current_chunk.streamed_indices.push", 3]}, {"k": "base_materializing_stream:StreamedBatch::append_output_range", "hi": [".extend(repeat_n(streamed_idx, len))", 5]}]},
 frz:{m:'Every batch_size pairs, the noted pairs become real output columns.',st:4,f:['out'],code:[{"k": "base_materializing_stream:freeze_and_emit", "hi": ["self.freeze_all()?", 1]}, {"k": "base_materializing_stream:freeze_streamed_matched", "hi": ["let mut left_columns = materialize_columns(", 12]}]},
 flt:{m:'Checks the join\'s extra ON condition on each pair.',st:4,f:['out'],code:[{"k": "base_materializing_stream:freeze_streamed_matched", "hi": ["let mask =", 3]}]},
 inn:{m:'An inner join drops the pairs that fail the condition.',st:5,f:['out'],code:[{"k": "base_materializing_stream:freeze_streamed_matched", "hi": ["let filtered_batch = filter_record_batch", 3]}]},
 out:{m:'An outer join keeps every pair until it knows whether a row ends up with NULLs.',st:5,f:['out','ltab','miss'],code:[{"k": "base_materializing_stream:JoinedRecordBatches::push_batch_with_filter_metadata", "hi": ["self.filter_metadata.append_filter_metadata(", 5]}]},
 def:{m:'Decides, per left row, whether it matched or gets NULLs.',st:5,f:['ltab','miss'],code:[{"k": "base_materializing_stream:filter_joined_batch", "hi": ["get_corrected_filter_mask", 3]}]},
 emit:{m:'Finished output batches leave the join.',st:5,f:['out'],code:[{"k": "base_materializing_stream:emit_completed_joined_batches", "hi": ["emitter.emit(record_batch)", 1]}]},
};
FIG.today=()=>graph(860,590,[
 {id:'sin',sel:1,x:20,y:30,w:150,h:50,t1:'Streamed input',t2:'sorted on the keys'},
 {id:'scur',sel:1,x:210,y:30,w:170,h:50,t1:'streamed cursor',t2:'one row at a time'},
 {id:'bin',sel:1,x:20,y:190,w:150,h:50,t1:'Buffered input',t2:'sorted on the keys'},
 {id:'bgrp',sel:1,x:210,y:190,w:170,h:50,t1:'buffered key group',t2:'batch deque, may spill'},
 {id:'cmp',sel:1,x:420,y:110,w:120,h:50,t1:'compare keys'},
 {id:'less',sel:1,x:590,y:20,w:210,h:46,t1:'Less: null-join the row',t2:'outer joins only'},
 {id:'eq',sel:1,x:590,y:112,w:210,h:46,t1:'Equal: row × whole group'},
 {id:'gt',sel:1,x:590,y:204,w:210,h:46,t1:'Greater: next key group',t2:'Full keeps unmatched rows'},
 {id:'rec',sel:1,x:590,y:300,w:210,h:56,t1:'record pairs',t2:'a u64 index pair per match'},
 {id:'frz',sel:1,x:320,y:300,w:200,h:56,t1:'freeze',t2:'gather columns by index'},
 {id:'flt',sel:1,x:40,y:300,w:210,h:56,t1:'evaluate the join filter'},
 {id:'inn',sel:1,x:40,y:420,w:210,h:56,t1:'Inner: drop failing pairs',t2:'right away'},
 {id:'out',sel:1,x:320,y:420,w:200,h:56,t1:'Outer: stage every pair',t2:'+ row id and passed flag'},
 {id:'def',sel:1,x:590,y:420,w:210,h:56,t1:'deferred filter',t2:'get_corrected_filter_mask'},
 {id:'emit',sel:1,x:320,y:520,w:200,h:48,t1:'output coalescer, emit'},
],[
 {id:'e1',p:[[170,55],[208,55]]},{id:'e2',p:[[170,215],[208,215]]},
 {id:'e3',p:[[380,55],[400,55],[400,125],[418,125]]},{id:'e4',p:[[380,215],[400,215],[400,145],[418,145]]},
 {id:'e5',p:[[540,125],[565,125],[565,43],[588,43]],l:[575,90,'start','<']},
 {id:'e6',p:[[540,135],[588,135]],l:[564,129,'middle','=']},
 {id:'e7',p:[[540,145],[565,145],[565,227],[588,227]],l:[575,190,'start','>']},
 {id:'e8',p:[[800,43],[835,43],[835,328],[802,328]]},{id:'e9',p:[[800,135],[835,135]],noarrow:true},
 {id:'e10',p:[[590,328],[522,328]],l:[556,318,'middle','full']},
 {id:'e11',p:[[320,328],[252,328]]},
 {id:'e12',p:[[120,356],[120,418]],l:[112,395,'end','Inner']},
 {id:'e13',p:[[200,356],[200,388],[420,388],[420,418]],l:[300,382,'middle','Left, Right, Full']},
 {id:'e14',p:[[520,448],[588,448]]},
 {id:'e15',p:[[145,476],[145,544],[318,544]]},{id:'e16',p:[[695,476],[695,544],[522,544]]},
],'Data flow of the sort-merge join on main');

FIG.runs=()=>{const cells=(x,y,vals,w=44)=>vals.map((v,i)=>`<rect class="cell" x="${x+i*w}" y="${y}" width="${w-4}" height="28" rx="4"/><text class="tm" x="${x+i*w+(w-4)/2}" y="${y+19}" text-anchor="middle">${v}</text>`).join('');
 return svg(860,300,`<g data-id="before"><text class="t1" x="20" y="26">main</text><text class="t2" x="70" y="26">one StreamedJoinedChunk per buffered batch</text>`+
 `<text class="tm" x="20" y="64">streamed_indices</text>`+cells(170,44,['7','7','7','7','7','…','7'])+`<text class="t2" x="490" y="64">100 × u64</text>`+
 `<text class="tm" x="20" y="106">buffered_indices</text>`+cells(170,86,['100','101','102','103','104','…','199'])+`<text class="t2" x="490" y="106">100 × u64, plus a validity bit each</text></g>`+
 `<line x1="20" x2="840" y1="146" y2="146" stroke="currentColor" opacity=".2"/>`+
 `<g data-id="after"><text class="t1" x="20" y="182">this PR</text><text class="t2" x="80" y="182">one entry in StreamedBatch::runs</text>`+
 `<g class="fn" tabindex="0" role="button" aria-label="Open PairRun" data-fn="head_materializing_stream:PairRun">`+
 [['streamed_row','7'],['buffered_batch_idx','Some(2)'],['buffered_row','100'],['len','100']].map((f,i)=>`<rect class="nd new" x="${20+i*190}" y="200" width="180" height="56" rx="8"/><text class="t2" x="${110+i*190}" y="222" text-anchor="middle">${f[0]}</text><text class="tm" x="${110+i*190}" y="244" text-anchor="middle">${f[1]}</text>`).join('')+`</g></g>`,
 'Streamed row 7 matching buffered rows 100 to 199, recorded as 200 indices on main and as one PairRun in the PR')};

FIG.freeze=()=>graph(860,590,[
 {id:'fae',x:10,y:20,w:150,h:44,t1:'freeze_and_emit',mono:1,fn:'head_materializing_stream:freeze_and_emit'},
 {id:'fall',x:190,y:20,w:130,h:44,t1:'freeze_all',mono:1,fn:'head_materializing_stream:freeze_all'},
 {id:'fstr',x:350,y:20,w:150,h:44,t1:'freeze_streamed',mono:1,st:'chg',fn:'head_materializing_stream:freeze_streamed'},
 {id:'fruns',x:530,y:20,w:150,h:44,t1:'freeze_runs',mono:1,st:'new',fn:'head_materializing_stream:freeze_runs'},
 {id:'fbuf',x:190,y:96,w:130,h:44,t1:'freeze_buffered',t2:'Full joins only',fn:'head_materializing_stream:freeze_buffered'},
 {id:'rsum',x:10,y:190,w:180,h:44,t1:'RunsSummary::new',mono:1,st:'new',fn:'head_materializing_stream:RunsSummary::new'},
 {id:'mp',x:220,y:190,w:190,h:44,t1:'materialize_pairs',mono:1,st:'new',fn:'head_materializing_stream:materialize_pairs'},
 {id:'ka',x:440,y:190,w:180,h:44,t1:'KeptPairs::append',mono:1,st:'new',fn:'head_materializing_stream:KeptPairs::append'},
 {id:'mk',x:650,y:190,w:200,h:44,t1:'materialize_kept_pairs',mono:1,st:'new',fn:'head_materializing_stream:materialize_kept_pairs'},
 {id:'sr',x:10,y:300,w:180,h:54,t1:'StreamedRows::new',t2:'Range · Repeated · Indices',st:'new',fn:'head_materializing_stream:StreamedRows::new'},
 {id:'br',x:205,y:300,w:250,h:54,t1:'buffered_rows',t2:'Range · Ranges · Batch · Interleaved · Nulls',st:'chg',fn:'head_materializing_stream:buffered_rows'},
 {id:'pf',x:470,y:300,w:180,h:54,t1:'passed_or_first_of_row',t2:'outer joins',st:'new',fn:'head_materializing_stream:passed_or_first_of_row'},
 {id:'ma',x:665,y:300,w:185,h:54,t1:'materialize_all_pairs',t2:'when not filtering first',st:'new',fn:'head_materializing_stream:materialize_all_pairs'},
 {id:'cr',x:205,y:410,w:250,h:44,t1:'copy_ranges',mono:1,st:'new',fn:'head_materializing_stream:copy_ranges'},
 {id:'cp',x:30,y:510,w:200,h:44,t1:'copy_primitive_ranges',mono:1,st:'new',fn:'head_materializing_stream:copy_primitive_ranges'},
 {id:'cb',x:245,y:510,w:200,h:44,t1:'copy_byte_ranges',t2:'unsafe · bytes without nulls',st:'new',fn:'head_materializing_stream:copy_byte_ranges'},
 {id:'gr',x:460,y:510,w:150,h:44,t1:'gather_ranges',mono:1,st:'new',fn:'head_materializing_stream:gather_ranges'},
 {id:'g1',x:665,y:396,w:185,h:28,t1:'freeze_streamed_matched',st:'gone',fn:'base_materializing_stream:freeze_streamed_matched'},
 {id:'g2',x:665,y:430,w:185,h:28,t1:'freeze_inner_filtered',st:'gone',fn:'base_materializing_stream:freeze_inner_filtered'},
 {id:'g3',x:665,y:464,w:185,h:28,t1:'StreamedJoinedChunk',st:'gone',fn:'base_materializing_stream:StreamedJoinedChunk'},
 {id:'g4',x:665,y:498,w:185,h:28,t1:'MatchedChunk',st:'gone',fn:'base_materializing_stream:MatchedChunk'},
 {id:'g5',x:665,y:532,w:185,h:28,t1:'start_chunk',st:'gone',fn:'base_materializing_stream:StreamedBatch::start_chunk'},
],[
 {id:'x1',p:[[160,42],[188,42]]},{id:'x2',p:[[320,42],[348,42]]},{id:'x3',p:[[500,42],[528,42]]},{id:'x4',p:[[255,64],[255,94]]},
 {id:'x5',p:[[605,64],[605,150],[100,150],[100,188]],acc:1},{id:'x6',p:[[315,150],[315,188]],acc:1},
 {id:'x7',p:[[530,150],[530,188]],acc:1,l:[538,172,'start','few kept (Inner)']},{id:'x8',p:[[605,150],[750,150],[750,188]],acc:1},
 {id:'x9',p:[[315,234],[315,270],[100,270],[100,298]],acc:1},{id:'x10',p:[[330,270],[330,298]],acc:1},
 {id:'x11',p:[[315,270],[560,270],[560,298]],acc:1},{id:'x12',p:[[560,270],[757,270],[757,298]],acc:1},
 {id:'x13',p:[[330,354],[330,408]],acc:1,l:[338,388,'start','long runs']},
 {id:'x14',p:[[330,454],[330,480],[130,480],[130,508]],acc:1},{id:'x15',p:[[345,480],[345,508]],acc:1},{id:'x16',p:[[330,480],[535,480],[535,508]],acc:1},
],'Call graph of the freeze path in the PR',`<g data-id="glab"><text class="el" x="665" y="386">removed</text></g>`);

FIG.outer=()=>{const row=(id,y,label,res,kept,out)=>{let h=`<g data-id="${id}"><text class="t1" x="20" y="${y+20}">${label}</text>`;
 res.forEach((r,i)=>{h+=`<rect class="cell ${r?'ok':'no'}" x="${150+i*56}" y="${y}" width="50" height="30" rx="4"/><text class="tm" x="${175+i*56}" y="${y+20}" text-anchor="middle">${r?'pass':'fail'}</text>`});
 h+=`<path class="ed" d="M${150+res.length*56+4},${y+15} L400,${y+15}" marker-end="url(#ar)"/>`;
 kept.forEach((k,i)=>{h+=`<rect class="cell ${k==='p'?'keep':k?'ok':'no fade'}" x="${410+i*56}" y="${y}" width="50" height="30" rx="4"/><text class="tm" x="${435+i*56}" y="${y+20}" text-anchor="middle">${k==='p'?'first':k?'pass':'–'}</text>`});
 return h+`<path class="ed" d="M${410+kept.length*56+4},${y+15} L640,${y+15}" marker-end="url(#ar)"/><text class="t2" x="650" y="${y+20}">${out}</text></g>`};
 return svg(860,250,`<text class="t2" x="150" y="24">filter result per pair</text><text class="t2" x="410" y="24">materialized</text><text class="t2" x="650" y="24">after the deferred filter</text>`+
 row('r1',44,'row r1, 4 pairs',[0,0,0,0],['p',0,0,0],'r1 + NULLs, once')+row('r2',110,'row r2, 3 pairs',[1,0,1],[1,0,1],'r2 × 2 joined rows')+
 `<rect class="cell keep" x="20" y="190" width="30" height="20" rx="3"/><text class="t2" x="58" y="205">placeholder: its row's pairs all failed in this freeze</text>`+
 `<rect class="cell no fade" x="20" y="218" width="30" height="20" rx="3"/><text class="t2" x="58" y="233">never materialized (on main, every pair was)</text>`,'Which pairs an outer join materializes after filtering first')};

FIG.straddle=()=>{const seg=(x,y,w,t1,t2,cls)=>`<rect class="nd ${cls||''}" x="${x}" y="${y}" width="${w}" height="46" rx="6"/><text class="t1" x="${x+w/2}" y="${y+20}" text-anchor="middle">${t1}</text><text class="t2" x="${x+w/2}" y="${y+36}" text-anchor="middle">${t2}</text>`;
 return svg(860,270,`<g data-id="before"><text class="t1" x="20" y="54">before the fix</text>`+
 seg(150,30,180,'row 5 × right c2=10','passed')+seg(340,30,220,'null-joined buffered rows','of a group that matched nothing','chg')+seg(570,30,170,'rest of row 5','only pair failed: placeholder')+
 `<path class="ed acc" d="M150,86 L150,94 L740,94 L740,86"/><text class="el" x="445" y="112" text-anchor="middle">row 5's pairs are split, so the deferred filter sees two groups</text>`+
 `<text class="t2" x="150" y="132">output: 5 joined to 10, and 5 joined to NULLs (extra row)</text></g>`+
 `<line x1="20" x2="840" y1="150" y2="150" stroke="currentColor" opacity=".2"/>`+
 `<g data-id="after"><text class="t1" x="20" y="194">with the fix</text>`+
 seg(150,170,180,'row 5 × right c2=10','passed','new')+seg(340,170,170,'rest of row 5','frozen right away','new')+seg(520,170,220,'null-joined buffered rows','of a group that matched nothing')+
 `<text class="t2" x="150" y="246">output: 5 joined to 10 only</text></g>`,'Order of staged rows before and after the Full join fix')};

FIG.cols=()=>{const col=(x,y,t,sub,cls)=>`<rect class="nd ${cls||''}" x="${x}" y="${y}" width="96" height="40" rx="6"/><text class="tm" x="${x+48}" y="${y+25}" text-anchor="middle">${t}</text>`+(sub?`<text class="t2" x="${x+48}" y="${y+58}" text-anchor="middle">${sub}</text>`:'');
 return svg(860,200,`<g data-id="in"><text class="t1" x="20" y="24">incoming buffered batch</text>`+col(20,40,'a2','join key')+col(124,40,'b2','filter reads')+col(228,40,'c2','emitted')+col(332,40,'payload','not read')+`</g>`+
 `<g data-id="kept"><path class="ed" d="M440,60 L500,60" marker-end="url(#ar)"/><text class="el" x="470" y="50" text-anchor="middle">try_new</text>`+
 `<text class="t1" x="510" y="24">BufferedBatch keeps</text>`+col(510,40,'b2','','new')+col(614,40,'c2','','new')+
 `<text class="t2" x="510" y="104">+ join_arrays: a2, evaluated before the drop</text></g>`+
 `<g data-id="map"><text class="t2" x="20" y="150">buffered_projection = [1, 2]: kept position → input position</text>`+
 `<text class="t2" x="20" y="174">a spilled batch read back re-points key columns through it; a dropped key (a2) keeps its evaluated array</text></g>`,
 'Which buffered columns a batch keeps')};

/* ---------- steps ---------- */
const S=[
 {ch:'Start',vis:{intro:1},title:'',text:''},
 {ch:'Algo',title:'Sort both sides',text:'To join two tables on a key, first sort both by that key. Then one pass over each is enough.',vis:{fig:'algo',st:0}},
 {ch:'Algo',title:'Two cursors',text:'Put a cursor on each table. Left key 1 is smaller than right key 2, so nothing on the right can match it: move left.',vis:{fig:'algo',st:1},
  quiz:{q:'Left shows key 1 and right shows key 2. Which cursor moves?',options:['left','right','both'],answer:0,why:'The side with the smaller key moves.'}},
 {ch:'Algo',title:'Move the smaller side',text:'Now right key 2 is smaller than 3: move right. Each step moves whichever side is behind.',vis:{fig:'algo',st:2}},
 {ch:'Algo',title:'Keys match: take the whole group',text:'Both cursors show 3. Collect every right row with key 3, the *group*, and pair `b` with each.',vis:{fig:'algo',st:3}},
 {ch:'Algo',title:'Why the group is kept',text:'The next left row has key 3 too, so it pairs with the same group again. That is why the right group stays in memory.',vis:{fig:'algo',st:4},
  quiz:{q:'The next left row also has key 3. What does it pair with?',options:['nothing: the group was used','the same right group, again','the next right key'],answer:1,why:'Every left row with key 3 pairs with every right row with key 3.',before:{fig:'algo',st:3}}},
 {ch:'Algo',title:'Until one side runs out',text:'Keep comparing and moving. Rows that never met a partner are dropped, or output with NULLs in an outer join.',vis:{fig:'algo',st:5}},
 {ch:'Algo',title:'DataFusion\'s names',text:'The left side is *streamed*, one row at a time. The right side is *buffered*, one key group at a time.',vis:{fig:'algo',st:6}},
 {ch:'Today',title:'Two sorted inputs',text:'The *streamed* side moves one row at a time. The *buffered* side holds one key group at a time: every row with the same key.',vis:{duo:{st:1,f:['ltab','rtab','lcur','rcur']},focus:['sin','scur','bin','bgrp','e1','e2']}},
 {ch:'Today',title:'Compare, then branch',text:'Each turn compares the two keys. On a match, the streamed row is paired with the whole group.',vis:{duo:{st:3,f:[]},focus:['cmp','less','eq','gt','e3','e4','e5','e6','e7']}},
 {ch:'Today',title:'Record now, build later',text:'Matches are only recorded. Every `batch_size` pairs, a *freeze* builds the columns. This is the part the PR rewrites.',vis:{duo:{st:4,f:['out']},focus:['rec','frz','flt','e8','e9','e10','e11']}},
 {ch:'Today',title:'Outer joins wait',text:'Inner joins drop failing pairs right away. Outer joins stage every pair, and a deferred filter decides later whether a row gets NULLs.',vis:{duo:{st:5,f:['ltab','rtab','out','miss']},focus:['flt','inn','out','def','emit','e12','e13','e14','e15','e16']}},
 {ch:'Today',title:'The same loop in code',text:'The highlighted arm is the match case: pair the row with the group, then move to the next row.',vis:{code:{k:'fns',file:'base_materializing_stream',names:['join'],hi:['Ordering::Equal',8],plain:1}}},
 {ch:'Runs',title:'On main: two numbers per match',text:'A streamed row matching 100 buffered rows writes 200 indices, into a fresh chunk for each buffered batch.',vis:{fig:'runs',focus:['before']},th:['why-runs']},
 {ch:'Runs',title:'In the PR: one PairRun',text:'The same match is one record. The vector is reused across freezes.',vis:{fig:'runs',focus:['after']},th:['why-runs']},
 {ch:'Runs',title:'The diff',text:'`StreamedJoinedChunk` and its helpers are gone, and `append_output_pairs` pushes a run.',vis:{code:{k:'diff',hunks:['materializing_stream:885','materializing_stream:918']}}},
 {ch:'Freeze',title:'A new entry point',text:'`freeze_streamed` hands the runs to `freeze_runs`, which first summarizes them in one pass.',vis:{fig:'freeze',zoom:1,focus:['fae','fall','fstr','fruns','fbuf','rsum','x1','x2','x3','x4','x5'],legend:1}},
 {ch:'Freeze',title:'Each side picks a shape',text:'Slice, copy ranges, repeat a row, or gather. Copying wins when runs average 12+ rows.',vis:{fig:'freeze',zoom:1,focus:['mp','sr','br','x9','x10','x6'],legend:1},th:['representations']},
 {ch:'Freeze',title:'Hand-written copy kernels',text:'Long buffered runs are copied by new kernels. The byte kernel adds the file\'s only `unsafe`.',vis:{fig:'freeze',zoom:1,focus:['br','cr','cp','cb','gr','x13','x14','x15','x16'],legend:1},th:['kernels','utf8view','null-bytes']},
 {ch:'Freeze',title:'Filter first',text:'The filter runs on just its own columns. Other columns are built only for the pairs it keeps.',vis:{fig:'freeze',zoom:1,focus:['mp','pf','ma','ka','mk','x11','x12','x7','x8','x6'],legend:1},th:['kept-pairs']},
 {ch:'Freeze',title:'What was removed',text:'The two old freeze paths and the per-pair chunks are gone.',vis:{fig:'freeze',zoom:1,focus:['g1','g2','g3','g4','g5','glab'],legend:1}},
 {ch:'Freeze',title:'Old freeze vs new',text:'Left: `main`. Right: the PR. Click any function in the diagrams to jump to it.',vis:{code:{k:'side',before:{file:'base_materializing_stream',names:['freeze_streamed','freeze_streamed_matched','freeze_inner_filtered']},after:{file:'head_materializing_stream',names:['freeze_streamed','freeze_runs','materialize_pairs']}}}},
 {ch:'Outer',title:'Outer joins filter first too',text:'Passing pairs are built. A row whose pairs all fail keeps just its first pair, as a placeholder.',vis:{fig:'outer',focus:['r1','r2']},th:['placeholder-dict','mutants']},
 {ch:'Outer',title:'A wrong-results bug',text:'In a Full join, another group\'s NULL rows could land between one row\'s pairs. That row came out twice.',vis:{fig:'straddle',focus:['before']},th:['straddle']},
 {ch:'Outer',title:'The fix',text:'When a row straddles a freeze, the rest of its pairs are frozen right away.',vis:{fig:'straddle',focus:['after']},th:['straddle','main-loop']},
 {ch:'Outer',title:'The fix in code',text:'The match arm calls `pair_rest_of_streamed_row` only when a freeze is needed.',vis:{code:{k:'diff',hunks:['materializing_stream:1624']}},th:['main-loop']},
 {ch:'Columns',title:'Keep only what\'s read',text:'Buffered batches drop columns that are neither emitted nor filtered. Memory and spill files shrink.',vis:{fig:'cols',focus:['in','kept']},th:['item3-evidence','split-item3']},
 {ch:'Columns',title:'Reading spills back',text:'Key columns are re-pointed through `buffered_projection`. This came in the rebase onto #27346.',vis:{fig:'cols',focus:['map']},th:['rebase-27346','zero-col-spill']},
 {ch:'Columns',title:'The diff',text:'Projection when the stream is built, and the spill read-back.',vis:{code:{k:'diff',hunks:['materializing_stream:1438','materializing_stream:1977']}},th:['rebase-27346']},
 {ch:'Status',title:'The numbers',text:'From the author\'s table. Green: faster. Red: slower.',vis:{html:benchHtml},th:['bench','q72','tests']},
 {ch:'Status',title:'Where the review stands',text:'All four reviewers have commented, and the author pushed fixes on Dec 9. Read their latest words.',vis:{intro:2},th:['status']},
];
const CH=['Start','Algo','Today','Runs','Freeze','Outer','Columns','Status'];
const CHN={Start:'Start',Algo:'The algorithm',Today:'How it works today',Runs:'Pairs as runs',Freeze:'The freeze',Outer:'Outer joins',Columns:'Buffered columns',Status:'Evidence & status'};

/* benchmark bars, parsed from the author's table in the PR description */
function benchHtml(){const rows=[];
  for(const l of D.threads.bench.quotes[0].body.split('\n')){const m=l.match(/^\|\s*`([^`]+)`(\s*\(new\))?\s*\|\s*([\d.]+ ms)\s*\|\s*([\d.]+ ms)\s*\|\s*([+-][\d]+)%\s*\|/);if(m)rows.push({n:m[1]+(m[2]?' (new)':''),a:m[3],b:m[4],p:+m[5]})}
  return benchBars('sort_merge_join benchmark, base vs this PR',rows,'Best of four rounds on an Apple M5 Max, from the PR description. Hover a bar for the times.')}
