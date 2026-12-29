import http from 'k6/http';
import { check } from 'k6';

const COMMON = ['love', 'life', 'world', 'truth', 'friend'];   // replace with your common words
const RARE   = ['word1', 'word2', 'word3', 'word4', 'word5'];  // replace with your rare words

const BASE = __ENV.BASE_URL || 'http://localhost:8080';

export const options = {
    summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
    scenarios: {
        search: {
            executor: 'constant-arrival-rate',   // starts N requests per second, no matter how slow responses are
            rate: Number(__ENV.RATE || 100),     // 100 requests per second
            timeUnit: '1s',
            duration: __ENV.DURATION || '2m',
            preAllocatedVUs: 50,                 // virtual users ready at the start
            maxVUs: 300,                         // k6 adds more if responses get slow
        },
    },
    thresholds: {
        // Report each word type separately; set real limits after your first run
        'http_req_duration{qtype:common}': ['p(99)<1000'],
        'http_req_duration{qtype:rare}':   ['p(99)<1000'],
        'http_req_failed': ['rate<0.01'],
    },
};

const pick = (arr) => arr[Math.floor(Math.random() * arr.length)];

export default function () {
    const common = Math.random() < 0.5;
    const q = common ? pick(COMMON) : pick(RARE);
    const res = http.get(`${BASE}/api/v1/search?q=${encodeURIComponent(q)}`, {
        tags: { qtype: common ? 'common' : 'rare', name: 'search' },
    });
    check(res, { 'status 200': (r) => r.status === 200 });
}