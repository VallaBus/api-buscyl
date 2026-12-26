// Persisted, exact integer fixed-point token buckets. One token is 3.6 million
// units so integer millisecond refill is exact for both minute and hour rates.
const UNIT=3600000, RESERVE=2;
const KEYS=['minute','hour','aux'];
const fields=['minuteRate','minuteBurst','hourRate','hourBurst','auxRate','auxBurst'];
const dayPattern=/^\d{4}-\d{2}-\d{2}$/;
const integer=(n,max)=>Number.isSafeInteger(n)&&n>=0&&n<=max;
export function validRateProfile(p){
 return !!p&&Object.keys(p).length===fields.length&&integer(p.minuteRate,60000)&&integer(p.minuteBurst,60000)&&
  integer(p.hourRate,3600000)&&integer(p.hourBurst,3600000)&&integer(p.auxRate,1)&&integer(p.auxBurst,1);
}
const sameProfile=(a,b)=>fields.every(k=>a[k]===b[k]);
const capacity=(p,k)=>p[`${k}Burst`]*UNIT;
const refill=(p,k)=>p[`${k}Rate`]*(k==='hour'?1:60);
export function validRateState(s,ledger){
 if(!s||s.version!==1||!validRateProfile(s.profile)||!Number.isSafeInteger(s.at)||s.at<0||
  !Number.isSafeInteger(s.lastReservationAt)||s.lastReservationAt<0||s.lastReservationAt>s.at||s.lastReservationAt>ledger.lastStart||
  !s.tokens||Object.keys(s.tokens).length!==3||!KEYS.every(k=>integer(s.tokens[k],capacity(s.profile,k)))||
  !dayPattern.test(s.auxTelemetry?.day||'')||s.auxTelemetry.day>ledger.day||!Number.isSafeInteger(s.auxTelemetry.count)||s.auxTelemetry.count<0||
  s.auxTelemetry.day===ledger.day&&s.auxTelemetry.count>ledger.counts.realtime)return false;
 return true;
}
export function initializeRate(previous,profile,t,ledger,day){
 if(!Number.isSafeInteger(t)||t<0||t<ledger.lastStart||previous&&t<previous.at)throw Error('origin_clock_reversed');
 // First activation, a different reviewed profile, or spend in legacy mode
 // starts empty, never grants a replacement burst or refunds known traffic.
 if(previous&&sameProfile(previous.profile,profile)&&previous.lastReservationAt===ledger.lastStart)return previous;
 const auxTelemetry=previous?.auxTelemetry?.day===day?{...previous.auxTelemetry}:{day,count:0};
 return {version:1,profile:{...profile},at:t,lastReservationAt:ledger.lastStart,tokens:{minute:0,hour:0,aux:0},auxTelemetry};
}
export function projectRate(s,t){
 if(!Number.isSafeInteger(t)||t<s.at)throw Error('origin_clock_reversed');
 const elapsed=t-s.at,tokens={};
 for(const k of KEYS){
  const cap=capacity(s.profile,k),per=refill(s.profile,k),old=s.tokens[k];
  // Avoid overflow even after very long shutdown or clock advance.
  tokens[k]=per>0&&elapsed>=Math.ceil((cap-old)/per)?cap:old+elapsed*per;
 }
 return {...s,at:t,tokens};
}
function delayFor(s,k,required){
 if(s.tokens[k]>=required)return 0;
 const per=refill(s.profile,k);
 return per>0&&capacity(s.profile,k)>=required?Math.ceil((required-s.tokens[k])/per):null;
}
export function rateDecision(s,aux=false,staticLane=false){
 const minimum=(aux||staticLane?1+RESERVE:1)*UNIT;
 const needs=[delayFor(s,'minute',minimum),delayFor(s,'hour',minimum)];if(aux)needs.push(delayFor(s,'aux',UNIT));
 return {allowed:needs.every(n=>n===0),waitMs:needs.some(n=>n===null)?null:Math.max(...needs)};
}
export function reserveRate(s,aux,day,staticLane=false){
 if(!rateDecision(s,aux,staticLane).allowed)throw Error('rate reservation without tokens');
 const telemetry=s.auxTelemetry.day===day?s.auxTelemetry:{day,count:0};
 return {...s,lastReservationAt:s.at,tokens:{minute:s.tokens.minute-UNIT,hour:s.tokens.hour-UNIT,aux:s.tokens.aux-(aux?UNIT:0)},
  auxTelemetry:{day,count:telemetry.count+(aux?1:0)}};
}
export function rateView(s,t,day,normalBusy=false){
 const v=projectRate(s,t),direct=rateDecision(v),aux=rateDecision(v,true);
 const total=Math.floor(Math.min(v.tokens.minute,v.tokens.hour)/UNIT);
 const auxRemaining=normalBusy?0:Math.max(0,Math.floor(Math.min(v.tokens.minute-RESERVE*UNIT,v.tokens.hour-RESERVE*UNIT,v.tokens.aux)/UNIT));
 const next=decision=>decision.waitMs===null?null:new Date(t+decision.waitMs).toISOString();
 return {remaining:total,auxRemaining,auxCount:v.auxTelemetry.day===day?v.auxTelemetry.count:0,
  rate:{minute:{refill:v.profile.minuteRate,burst:v.profile.minuteBurst,tokens:v.tokens.minute/UNIT},
   hour:{refill:v.profile.hourRate,burst:v.profile.hourBurst,tokens:v.tokens.hour/UNIT},
   auxiliary:{refill:v.profile.auxRate,burst:v.profile.auxBurst,tokens:v.tokens.aux/UNIT,reserve:RESERVE,normalBusy},
   nextAvailableAt:next(direct),auxiliaryNextAvailableAt:normalBusy?null:next(aux)}};
}
