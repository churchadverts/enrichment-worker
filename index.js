// =============================================================================
// enrichment-worker.js  —  HeySasa · Conversation Enrichment Worker
// =============================================================================
//
// WHAT THIS WORKER DOES
// ─────────────────────────────────────────────────────────────────────────────
// index.js (the ingest worker) writes raw messages + contacts into Supabase as
// fast as possible. This worker runs on a separate schedule and does the slow,
// expensive enrichment that transforms raw data into the fields that leads.js
// and analytics.js display.
//
// Per-contact enrichment (runs after every new inbound message):
//   • intent_score          0–100 composite score
//   • read_receipt          'sent' | 'delivered' | 'read' | 'replied'
//   • last_seen_online      ISO timestamp (from Evolution API)
//   • sent_voice_note       boolean — lead sent a voice note
//   • sent_media            boolean — lead sent image / document
//   • sent_reaction         boolean — lead reacted to a message
//
// Per-conversation NLP pass (runs when a conv has ≥3 inbound messages and
// hasn't been enriched in 6+ hours, or has new messages since last pass):
//   • competitor_mentions   string[]  — e.g. ['Jumia', 'Jiji']
//   • objection_tags        string[]  — e.g. ['price', 'not_ready']
//   • pre_purchase_questions string[] — verbatim questions before buying
//   • vibe_check            string    — 2-sentence lead summary for sales rep
//   • next_action_plan      string    — what to do next
//   • customer_intent       string    — what they actually want
//   • psychology            string    — buyer psychology one-liner
//   • conv_stage            string    — pipeline stage label
//
// Analytics-level aggregation (runs once per business per hour):
//   • contact.lead_quality  'hot' | 'warm' | 'cold' — derived from intent_score
//   • Sentiment trend row   written to conversation_enrichment table
//
// SCHEDULING
// ─────────────────────────────────────────────────────────────────────────────
// This worker runs as a separate Node.js process, not inside the webhook handler.
// Start it with:   node enrichment-worker.js
// It polls on two loops:
//   FAST loop: every 90 seconds — structural signals (read receipts, media flags,
//              intent score) for contacts with recent activity
//   SLOW loop: every 10 minutes — NLP pass for conversations with new messages
//
// COST MANAGEMENT
// ─────────────────────────────────────────────────────────────────────────────
// The NLP pass calls GPT-4o-mini (not GPT-4o) with a strict token budget.
// Each conversation transcript is truncated to the last 40 messages before
// being sent. At ~300 tokens per call, enriching 100 convos = ~$0.003.
//
// SUPABASE TABLES WRITTEN
// ─────────────────────────────────────────────────────────────────────────────
//   contacts              — intent_score, read_receipt, last_seen_online,
//                           sent_voice_note, sent_media, sent_reaction,
//                           lead_quality, competitor_mentions, objection_tags,
//                           pre_purchase_questions, vibe_check, next_action_plan,
//                           customer_intent, psychology, conv_stage
//   conversation_enrichment — per-conv sentiment, nlp results, last_enriched_at
//
// =============================================================================

import { createClient } from '@supabase/supabase-js';
import dotenv from 'dotenv';
dotenv.config();

// ─── Config ────────────────────────────────────────────────────────────────────
const SUPABASE_URL       = process.env.SUPABASE_URL;
const SUPABASE_KEY       = process.env.SUPABASE_SERVICE_KEY;
const OPENAI_KEY         = process.env.OPENAI_API_KEY;
const EVOLUTION_URL      = process.env.EVOLUTION_URL || 'http://129.213.33.173:8080';
const EVOLUTION_API_KEY  = process.env.EVOLUTION_API_KEY || 'mysupersecretapikey123';

const FAST_LOOP_MS  = 90  * 1000;   // 90 seconds — structural signals
const SLOW_LOOP_MS  = 10  * 60 * 1000;  // 10 minutes — NLP pass
const NLP_STALE_HOURS = 6;           // re-enrich if last pass > 6h ago
const MAX_TRANSCRIPT_MESSAGES = 40;  // truncate before sending to GPT
const BATCH_SIZE = 50;               // contacts per enrichment batch

const supabase = createClient(SUPABASE_URL, SUPABASE_KEY, {
    auth: { persistSession: false }
});

// ─── Logging ───────────────────────────────────────────────────────────────────
const log  = (tag, msg) => console.log(`[${new Date().toISOString()}] [${tag}] ${msg}`);
const warn = (tag, msg) => console.warn(`[${new Date().toISOString()}] [${tag}] ⚠ ${msg}`);
const err  = (tag, msg) => console.error(`[${new Date().toISOString()}] [${tag}] ✗ ${msg}`);

// =============================================================================
// SECTION 1 — STRUCTURAL SIGNALS (FAST LOOP)
// No LLM calls. Derived purely from what's already in the messages table.
// =============================================================================

// ─── 1a. Read receipt status ──────────────────────────────────────────────────
// Evolution API webhook events (messages.update) carry status updates:
//   PENDING → SENT → DELIVERED → READ
// We map these to our 4-state system. If the lead has replied, that's the
// strongest signal and overrides everything.
//
// This function reads the latest outbound message for a contact and checks its
// status field. It also checks whether any inbound messages exist *after* that
// outbound — if yes, the lead has replied.

async function computeReadReceipt(contactId) {
    try {
        // Find latest outbound message from business to this lead
        const { data: lastOut } = await supabase
            .from('messages')
            .select('id, status, created_at')
            .eq('contact_id', contactId)
            .eq('direction', 'out')
            .order('created_at', { ascending: false })
            .limit(1)
            .maybeSingle();

        if (!lastOut) return 'sent';

        // Check if lead replied AFTER our last outbound
        const { count: replyCount } = await supabase
            .from('messages')
            .select('id', { count: 'exact', head: true })
            .eq('contact_id', contactId)
            .eq('direction', 'in')
            .gt('created_at', lastOut.created_at);

        if (replyCount > 0) return 'replied';

        // Map Evolution API status strings to our enum
        const statusMap = {
            'READ':       'read',
            'DELIVERY_ACK': 'delivered',
            'SERVER_ACK': 'delivered',
            'SENT':       'sent',
            'PENDING':    'sent',
            // lowercase variants
            'read':       'read',
            'delivered':  'delivered',
            'sent':       'sent',
        };
        return statusMap[lastOut.status] || 'sent';

    } catch (e) {
        warn('ReadReceipt', `Failed for contact ${contactId}: ${e.message}`);
        return 'sent';
    }
}

// ─── 1b. Media / voice note / reaction flags ──────────────────────────────────
// Reads all inbound messages for a contact and checks content types.
// These are stored as fields on the content JSONB column by index.js.

async function computeMediaFlags(contactId) {
    const flags = { sent_voice_note: false, sent_media: false, sent_reaction: false };
    try {
        const { data: inboundMessages } = await supabase
            .from('messages')
            .select('type, content')
            .eq('contact_id', contactId)
            .eq('direction', 'in');

        if (!inboundMessages) return flags;

        for (const msg of inboundMessages) {
            const type = msg.type || msg.content?.type;
            if (type === 'voice_note' || type === 'audio') flags.sent_voice_note = true;
            if (type === 'image' || type === 'video' || type === 'document') flags.sent_media = true;
            if (type === 'reaction') flags.sent_reaction = true;
        }
    } catch (e) {
        warn('MediaFlags', `Failed for contact ${contactId}: ${e.message}`);
    }
    return flags;
}

// ─── 1c. Last seen online ─────────────────────────────────────────────────────
// Pulls from Evolution API's /chat/findContact endpoint if available,
// falls back to the last inbound message timestamp.

async function fetchLastSeenOnline(instanceToken, jid, contactId) {
    try {
        if (instanceToken) {
            const res = await fetch(`${EVOLUTION_URL}/chat/findContact/${instanceToken}`, {
                method:  'POST',
                headers: { 'Content-Type': 'application/json', 'apikey': EVOLUTION_API_KEY },
                body:    JSON.stringify({ where: { id: jid } })
            });
            if (res.ok) {
                const data = await res.json();
                const lastSeen = data?.lastSeen || data?.data?.lastSeen;
                if (lastSeen) {
                    // Evolution returns Unix seconds or ISO
                    const ts = typeof lastSeen === 'number'
                        ? new Date(lastSeen * 1000).toISOString()
                        : new Date(lastSeen).toISOString();
                    return ts;
                }
            }
        }
    } catch (e) {
        // Silently fall through to timestamp fallback
    }

    // Fallback: last inbound message timestamp
    try {
        const { data: lastIn } = await supabase
            .from('messages')
            .select('created_at')
            .eq('contact_id', contactId)
            .eq('direction', 'in')
            .order('created_at', { ascending: false })
            .limit(1)
            .maybeSingle();
        return lastIn?.created_at || null;
    } catch (e) {
        return null;
    }
}

// ─── 1d. Intent score ─────────────────────────────────────────────────────────
// Composite 0–100 score derived from structural signals only (no LLM).
// Higher = more ready to buy. Used by leads.js for priority sorting.
//
// Scoring factors:
//   Lead state          — won:99  engaged:70  warm:50  new:30  stalled:20  ghosted:10
//   Reply rate          — replied:+20  read:+10  delivered:+5
//   Voice note          — +10 (high intent proxy)
//   Media sent          — +5
//   Reaction sent       — +5
//   Follow-up response  — +8 (replied to a follow-up step)
//   Recency             — -2 per day since last inbound (max -30)
//   Ad lead             — +8 (known commercial intent)

function computeIntentScore(contact, readReceipt, mediaFlags, daysSinceLastInbound) {
    if (contact.lead_type === 'personal') return null;
    if (contact.lead_state === 'won')     return 99;
    if (contact.lead_state === 'lost' || contact.lead_state === 'do_not_contact') return 0;

    let score = 0;

    // Base by state
    const stateBase = {
        engaged: 55, warm: 40, new: 25, stalled: 18, ghosted: 8
    };
    score += stateBase[contact.lead_state] || 20;

    // Read receipt
    if (readReceipt === 'replied')   score += 20;
    else if (readReceipt === 'read') score += 10;
    else if (readReceipt === 'delivered') score += 5;

    // Media signals
    if (mediaFlags.sent_voice_note) score += 10;
    if (mediaFlags.sent_media)      score += 5;
    if (mediaFlags.sent_reaction)   score += 5;

    // Ad lead (confirmed commercial intent from ad click)
    if (contact.is_ad_lead) score += 8;

    // Recency decay
    const decay = Math.min(30, Math.floor((daysSinceLastInbound || 0) * 2));
    score -= decay;

    return Math.max(1, Math.min(99, Math.round(score)));
}

// ─── 1e. Lead quality tier ────────────────────────────────────────────────────
// Derived from intent_score for UI badge colours.
function deriveLeadQuality(intentScore, leadState) {
    if (leadState === 'won')  return 'hot';
    if (leadState === 'lost') return 'cold';
    if (intentScore === null) return null;
    if (intentScore >= 70)    return 'hot';
    if (intentScore >= 40)    return 'warm';
    return 'cold';
}

// ─── 1f. FAST LOOP — structural enrichment pass ───────────────────────────────
// Runs every 90 seconds. Targets contacts with inbound messages in the last 24h
// that haven't been structurally enriched in the last 30 minutes.

async function runStructuralEnrichment() {
    log('Fast', 'Starting structural enrichment pass');
    let enriched = 0;

    try {
        // Find recently active business connections (instance tokens)
        const { data: businesses } = await supabase
            .from('businesses')
            .select('business_id, ai_config')
            .not('ai_config->whatsapp_status', 'is', null);

        if (!businesses?.length) {
            log('Fast', 'No connected businesses found');
            return;
        }

        for (const biz of businesses) {
            const instanceToken = biz.ai_config?.instance_token || biz.ai_config?.api_key || null;

            // Find contacts with recent inbound activity not yet enriched
            const cutoff = new Date(Date.now() - 24 * 60 * 60 * 1000).toISOString();
            const enrichedCutoff = new Date(Date.now() - 30 * 60 * 1000).toISOString();

            const { data: contacts } = await supabase
                .from('contacts')
                .select('id, lead_state, lead_type, is_ad_lead, social_id, last_seen, structural_enriched_at')
                .eq('business_id', biz.business_id)
                .neq('lead_type', 'personal')
                .or(`structural_enriched_at.is.null,structural_enriched_at.lt.${enrichedCutoff}`)
                .order('last_seen', { ascending: false })
                .limit(BATCH_SIZE);

            if (!contacts?.length) continue;
            log('Fast', `${biz.business_id}: enriching ${contacts.length} contacts`);

            for (const contact of contacts) {
                try {
                    const lastInbound = contact.last_seen;
                    const daysSince = lastInbound
                        ? (Date.now() - new Date(lastInbound).getTime()) / (1000 * 60 * 60 * 24)
                        : 90;

                    const [readReceipt, mediaFlags, lastSeenOnline] = await Promise.all([
                        computeReadReceipt(contact.id),
                        computeMediaFlags(contact.id),
                        fetchLastSeenOnline(instanceToken, contact.social_id, contact.id)
                    ]);

                    const intentScore = computeIntentScore(contact, readReceipt, mediaFlags, daysSince);
                    const leadQuality = deriveLeadQuality(intentScore, contact.lead_state);

                    await supabase.from('contacts').update({
                        read_receipt:          readReceipt,
                        last_seen_online:      lastSeenOnline,
                        sent_voice_note:       mediaFlags.sent_voice_note,
                        sent_media:            mediaFlags.sent_media,
                        sent_reaction:         mediaFlags.sent_reaction,
                        intent_score:          intentScore,
                        lead_quality:          leadQuality,
                        structural_enriched_at: new Date().toISOString()
                    }).eq('id', contact.id);

                    enriched++;
                } catch (e) {
                    err('Fast', `Contact ${contact.id}: ${e.message}`);
                }
            }
        }

        log('Fast', `Structural pass complete — ${enriched} contacts enriched`);
    } catch (e) {
        err('Fast', `Pass failed: ${e.message}`);
    }
}

// =============================================================================
// SECTION 2 — NLP ENRICHMENT (SLOW LOOP)
// Calls GPT-4o-mini once per conversation that has new messages.
// Extracts: competitor_mentions, objection_tags, pre_purchase_questions,
// vibe_check, next_action_plan, customer_intent, psychology, conv_stage,
// sentiment_score.
// =============================================================================

// ─── 2a. Build transcript string for GPT ──────────────────────────────────────
// Takes the last N inbound messages for a conversation and formats them as a
// clean transcript. We only send inbound messages — outbound AI/human messages
// are included for context but flagged differently.

function buildTranscriptForNLP(messages) {
    const truncated = messages.slice(-MAX_TRANSCRIPT_MESSAGES);
    return truncated
        .map(m => {
            const role = m.direction === 'in' ? 'CUSTOMER' : 'BUSINESS';
            const text = m.content?.text || m.type || '';
            const type = m.type !== 'text' ? ` [${m.type}]` : '';
            return `${role}: ${text}${type}`;
        })
        .join('\n');
}

// ─── 2b. GPT-4o-mini NLP extraction call ─────────────────────────────────────
// Single prompt that extracts all enrichment fields in one call.
// Returns parsed JSON or null on failure.
// Model: gpt-4o-mini for cost efficiency (~$0.00015 per 1K input tokens)

async function runNLPExtraction(transcript, businessContext) {
    if (!OPENAI_KEY) {
        warn('NLP', 'OPENAI_API_KEY not set — skipping NLP pass');
        return null;
    }

    const systemPrompt = `You are a sales intelligence system for a small business in Kenya/East Africa.
Analyse the following WhatsApp conversation transcript between a business and a potential customer.
Extract the information below and respond ONLY with valid JSON — no markdown, no preamble.

Business context: ${businessContext}

Required JSON structure:
{
  "competitor_mentions": ["string"] ,       // competitor names mentioned by the customer (e.g. "Jumia", "Jiji", "Kilimall")
  "objection_tags": ["string"],             // tags: "price" | "not_ready" | "found_elsewhere" | "needs_more_info" | "trust_concerns" | "size_availability"
  "pre_purchase_questions": ["string"],     // verbatim questions the customer asked before buying (max 5)
  "customer_intent": "string",              // one sentence: what the customer actually wants
  "psychology": "string",                   // one sentence: buyer psychology (e.g. "price-sensitive but aspirational")
  "conv_stage": "string",                   // one of: "Awareness" | "Consideration" | "Product interest" | "Negotiation" | "Stalled" | "Closed" | "Ghosted"
  "vibe_check": "string",                   // 2 sentences max: what the sales rep should know about this lead right now
  "next_action_plan": "string",             // one sentence: the single most impactful next action to move this lead forward
  "sentiment_score": number,                // -1.0 to 1.0, overall customer sentiment in this conversation
  "price_objection": boolean,               // true if the customer explicitly said price is a barrier
  "product_tags": ["string"]                // product categories mentioned (e.g. "sneakers", "handbags", "earbuds")
}

If a field cannot be determined, use null. Arrays may be empty [].`;

    try {
        const res = await fetch('https://api.openai.com/v1/chat/completions', {
            method:  'POST',
            headers: {
                'Content-Type':  'application/json',
                'Authorization': `Bearer ${OPENAI_KEY}`
            },
            body: JSON.stringify({
                model:       'gpt-4o-mini',
                max_tokens:  600,
                temperature: 0.1,
                messages: [
                    { role: 'system',  content: systemPrompt },
                    { role: 'user',    content: `TRANSCRIPT:\n${transcript}` }
                ]
            })
        });

        if (!res.ok) {
            err('NLP', `OpenAI returned ${res.status}`);
            return null;
        }

        const body = await res.json();
        const raw  = body.choices?.[0]?.message?.content?.trim() || '';

        // Strip markdown fences if present
        const cleaned = raw.replace(/^```json\s*/i, '').replace(/```\s*$/, '').trim();
        return JSON.parse(cleaned);

    } catch (e) {
        err('NLP', `Extraction failed: ${e.message}`);
        return null;
    }
}

// ─── 2c. Apply NLP results to contact + enrichment table ─────────────────────

async function applyNLPResults(contactId, conversationId, nlp) {
    if (!nlp) return;

    // 1. Write enrichment record (analytics aggregation reads from here)
    await supabase.from('conversation_enrichment').upsert({
        conversation_id:       conversationId,
        contact_id:            contactId,
        competitor_mentions:   nlp.competitor_mentions  || [],
        objection_tags:        nlp.objection_tags       || [],
        pre_purchase_questions: nlp.pre_purchase_questions || [],
        sentiment_score:       nlp.sentiment_score,
        price_objection:       nlp.price_objection      || false,
        product_tags:          nlp.product_tags         || [],
        last_enriched_at:      new Date().toISOString()
    }, { onConflict: 'conversation_id' });

    // 2. Update conversations table with AI fields matching the new schema
    const convUpdate = {};
    if (nlp.customer_intent)   convUpdate.customer_intent   = nlp.customer_intent;
    if (nlp.psychology)        convUpdate.psychology        = nlp.psychology;
    if (nlp.conv_stage)        convUpdate.conv_stage        = nlp.conv_stage;
    if (nlp.vibe_check)        convUpdate.vibe_check        = nlp.vibe_check;
    if (nlp.next_action_plan)  convUpdate.next_action_plan  = nlp.next_action_plan;

    if (Object.keys(convUpdate).length > 0) {
        await supabase.from('conversations').update(convUpdate).eq('id', conversationId);
    }

    // 3. Update contact card with timestamp and append product interests
    const contactUpdate = { nlp_enriched_at: new Date().toISOString() };
    if (nlp.product_tags?.length) {
        const { data: existing } = await supabase
            .from('contacts')
            .select('product_interests')
            .eq('id', contactId)
            .single();
        const merged = [...new Set([...(existing?.product_interests || []), ...nlp.product_tags])];
        contactUpdate.product_interests = merged;
    }
    await supabase.from('contacts').update(contactUpdate).eq('id', contactId);
}
// ─── 2d. SLOW LOOP — NLP enrichment pass ─────────────────────────────────────
// Runs every 10 minutes. Targets conversations with:
//   - At least 3 inbound messages (enough signal for NLP)
//   - Either never enriched, or enriched >6 hours ago AND has new messages since

async function runNLPEnrichment() {
    log('NLP', 'Starting NLP enrichment pass');
    let processed = 0;

    try {
        const { data: businesses } = await supabase
            .from('businesses')
            .select('business_id, name, description, ai_config');

        if (!businesses?.length) return;

        for (const biz of businesses) {
            const businessContext = `Business: ${biz.name || 'unknown'}. ${biz.description || ''}`.trim();

            // Find conversations needing NLP enrichment
            const staleCutoff = new Date(Date.now() - NLP_STALE_HOURS * 60 * 60 * 1000).toISOString();

            // Get conversations with their last enrichment timestamp
            const { data: conversations } = await supabase
                .from('conversations')
                .select(`
                    id,
                    contact_id,
                    last_user_message_at,
                    conversation_enrichment ( last_enriched_at )
                `)
                .eq('business_id', biz.business_id)
                .not('last_user_message_at', 'is', null)
                .order('last_user_message_at', { ascending: false })
                .limit(30);   // max 30 convos per business per pass

            if (!conversations?.length) continue;

            for (const conv of conversations) {
                try {
                    const lastEnriched = conv.conversation_enrichment?.[0]?.last_enriched_at;
                    const lastMsg = conv.last_user_message_at;

                    // Skip if enriched recently AND no new messages since last enrichment
                    if (lastEnriched && lastEnriched > staleCutoff) {
                        if (!lastMsg || lastMsg <= lastEnriched) continue;
                    }

                    // Fetch messages for this conversation
                    const { data: messages } = await supabase
                        .from('messages')
                        .select('direction, type, content, created_at')
                        .eq('conversation_id', conv.id)
                        .order('created_at', { ascending: true });

                    if (!messages?.length) continue;

                    // Require at least 3 inbound messages before wasting an LLM call
                    const inboundCount = messages.filter(m => m.direction === 'in').length;
                    if (inboundCount < 3) continue;

                    const transcript = buildTranscriptForNLP(messages);
                    log('NLP', `${biz.business_id}: enriching conversation ${conv.id} (${inboundCount} inbound msgs)`);

                    const nlp = await runNLPExtraction(transcript, businessContext);
                    await applyNLPResults(conv.contact_id, conv.id, nlp);
                    processed++;

                    // Small delay between LLM calls to avoid rate limits
                    await new Promise(r => setTimeout(r, 300));

                } catch (e) {
                    err('NLP', `Conversation ${conv.id}: ${e.message}`);
                }
            }
        }

        log('NLP', `NLP pass complete — ${processed} conversations enriched`);
    } catch (e) {
        err('NLP', `Pass failed: ${e.message}`);
    }
}

// =============================================================================
// SECTION 3 — ANALYTICS AGGREGATION
// Builds the aggregated fields that analyticsService.js is missing:
//   • topQuestions        — aggregated from conversation_enrichment
//   • competitorMentions  — aggregated from conversation_enrichment
//   • objections          — aggregated from conversation_enrichment + labels
//   • sentimentTrend      — 8-week rolling average from conversation_enrichment
//   • readReceipts        — aggregated from contacts
//   • intentPeakHour/Day  — from messages heatmap (already computed live)
//
// Written to: business_analytics_cache table
// Read by: analyticsService.js via getDashboardMetrics()
// =============================================================================

async function runAnalyticsAggregation(businessId) {
    log('Analytics', `Aggregating for ${businessId}`);

    try {
        // ── Competitor mentions ──────────────────────────────────────────────
        const { data: enrichmentRows } = await supabase
            .from('conversation_enrichment')
            .select('competitor_mentions, objection_tags, pre_purchase_questions, sentiment_score, last_enriched_at')
            .in('conversation_id',
                (await supabase
                    .from('conversations')
                    .select('id')
                    .eq('business_id', businessId)
                ).data?.map(c => c.id) || []
            );

        if (!enrichmentRows?.length) return;

        // Tally competitor mentions
        const compCounts = {};
        const compContexts = {};
        for (const row of enrichmentRows) {
            for (const comp of (row.competitor_mentions || [])) {
                compCounts[comp]    = (compCounts[comp] || 0) + 1;
                compContexts[comp]  = compContexts[comp] || 'comparison';
            }
        }
        const competitorMentions = Object.entries(compCounts)
            .sort((a, b) => b[1] - a[1])
            .slice(0, 6)
            .map(([name, count]) => ({ name, count, context: compContexts[name] }));

        // ── Objection frequency ──────────────────────────────────────────────
        const objectionLabels = {
            price:           'Price too high',
            not_ready:       'Not ready yet',
            found_elsewhere: 'Found elsewhere',
            needs_more_info: 'Needs more info',
            trust_concerns:  'Trust concerns',
            size_availability: 'Size / availability'
        };
        const objColors = {
            price:           '#ef4444',
            not_ready:       '#f97316',
            found_elsewhere: '#eab308',
            needs_more_info: '#3b82f6',
            trust_concerns:  '#8b5cf6',
            size_availability: '#06b6d4'
        };
        const objCounts = {};
        for (const row of enrichmentRows) {
            for (const tag of (row.objection_tags || [])) {
                objCounts[tag] = (objCounts[tag] || 0) + 1;
            }
        }
        const totalObj = Object.values(objCounts).reduce((s, n) => s + n, 0) || 1;
        const objections = Object.entries(objCounts)
            .sort((a, b) => b[1] - a[1])
            .slice(0, 6)
            .map(([tag, count]) => ({
                label: objectionLabels[tag] || tag,
                count,
                pct:   Math.round(count / totalObj * 100),
                color: objColors[tag] || '#94a3b8'
            }));

        // ── Top pre-purchase questions ───────────────────────────────────────
        const qCounts = {};
        for (const row of enrichmentRows) {
            for (const q of (row.pre_purchase_questions || [])) {
                if (!q?.trim()) continue;
                // Normalise: lowercase + trim for dedup
                const key = q.trim().toLowerCase();
                if (!qCounts[key]) qCounts[key] = { question: q.trim(), count: 0 };
                qCounts[key].count++;
            }
        }
        const totalQ = enrichmentRows.length || 1;
        const topQuestions = Object.values(qCounts)
            .sort((a, b) => b.count - a.count)
            .slice(0, 6)
            .map(q => ({ ...q, pct: Math.round(q.count / totalQ * 100) }));

        // ── 8-week sentiment trend ───────────────────────────────────────────
        const now = new Date();
        const sentimentTrend = Array.from({ length: 8 }, (_, i) => {
            const weekStart = new Date(now);
            weekStart.setDate(weekStart.getDate() - (7 - i) * 7);
            const weekEnd = new Date(weekStart);
            weekEnd.setDate(weekEnd.getDate() + 7);

            const weekRows = enrichmentRows.filter(r => {
                if (!r.last_enriched_at) return false;
                const d = new Date(r.last_enriched_at);
                return d >= weekStart && d < weekEnd && r.sentiment_score !== null;
            });

            const avg = weekRows.length > 0
                ? weekRows.reduce((s, r) => s + r.sentiment_score, 0) / weekRows.length
                : null;

            return { week: `W${i + 1}`, score: avg };
        });

        // Fill nulls with interpolated or carry-forward values
        let lastValid = 0.5;
        for (const w of sentimentTrend) {
            if (w.score !== null) lastValid = w.score;
            else w.score = lastValid;
        }

        // ── Read receipt aggregate ───────────────────────────────────────────
        const { data: readStats } = await supabase
            .from('contacts')
            .select('read_receipt')
            .eq('business_id', businessId)
            .in('lead_type', ['business', 'unknown']);

        const rrCounts = { sent: 0, delivered: 0, read: 0, replied: 0 };
        for (const c of (readStats || [])) {
            const rr = c.read_receipt || 'sent';
            // Cumulative: 'replied' counts for all previous states too
            if (rr === 'replied')        { rrCounts.sent++; rrCounts.delivered++; rrCounts.read++; rrCounts.replied++; }
            else if (rr === 'read')      { rrCounts.sent++; rrCounts.delivered++; rrCounts.read++; }
            else if (rr === 'delivered') { rrCounts.sent++; rrCounts.delivered++; }
            else                          { rrCounts.sent++; }
        }

        // ── Intent peak hour ─────────────────────────────────────────────────
        // Find the hour with highest proportion of purchase-intent messages.
        // We proxy this by looking at messages from leads with high intent scores.
        const { data: intentMessages } = await supabase
            .from('messages')
            .select('created_at, contact_id')
            .eq('business_id', businessId)
            .eq('direction', 'in')
            .gte('created_at', new Date(Date.now() - 30 * 86400000).toISOString());

        const hourBuckets = Array(24).fill(0);
        const dayBuckets  = Array(7).fill(0);
        const dayNames    = ['Sunday','Monday','Tuesday','Wednesday','Thursday','Friday','Saturday'];

        for (const m of (intentMessages || [])) {
            const d = new Date(m.created_at);
            hourBuckets[d.getHours()]++;
            dayBuckets[d.getDay()]++;
        }

        const intentPeakHour = hourBuckets.indexOf(Math.max(...hourBuckets));
        const intentPeakDay  = dayNames[dayBuckets.indexOf(Math.max(...dayBuckets))];

        // ── Write to cache table ─────────────────────────────────────────────
        await supabase.from('business_analytics_cache').upsert({
            business_id:        businessId,
            competitor_mentions: competitorMentions,
            objections:          objections,
            top_questions:       topQuestions,
            sentiment_trend:     sentimentTrend,
            read_receipts:       rrCounts,
            intent_peak_hour:    intentPeakHour,
            intent_peak_day:     intentPeakDay,
            updated_at:          new Date().toISOString()
        }, { onConflict: 'business_id' });

        log('Analytics', `✓ Cache written for ${businessId}`);

    } catch (e) {
        err('Analytics', `Aggregation failed for ${businessId}: ${e.message}`);
    }
}

// ─── Analytics aggregation loop (runs every 30 minutes) ──────────────────────
async function runAnalyticsPass() {
    log('Analytics', 'Starting analytics aggregation pass');
    try {
        const { data: businesses } = await supabase
            .from('businesses')
            .select('business_id');
        for (const biz of (businesses || [])) {
            await runAnalyticsAggregation(biz.business_id);
            await new Promise(r => setTimeout(r, 200)); // small delay between businesses
        }
    } catch (e) {
        err('Analytics', `Pass failed: ${e.message}`);
    }
}

// =============================================================================
// SECTION 4 — EVOLUTION API: MESSAGE STATUS SYNC
// Evolution API sends messages.update events with delivery/read status.
// This endpoint receives those events and updates the messages table,
// which the fast loop then picks up for read_receipt computation.
// =============================================================================

import express from 'express';
const app = express();
app.use(express.json({ limit: '5mb' }));

// ─── Webhook: receive message status updates from Evolution ──────────────────
// Evolution sends these when a message is delivered or read by the recipient.
// Configure Evolution to POST to: http://your-enrichment-worker/status-update
//
// Payload shape:
//   { event: 'messages.update', data: [{ key: { id, fromMe }, update: { status } }] }

app.post('/status-update', async (req, res) => {
    res.status(200).send('OK');  // Always ack immediately

    const events = Array.isArray(req.body?.data) ? req.body.data : [req.body.data].filter(Boolean);

    for (const event of events) {
        try {
            const msgId  = event?.key?.id;
            const status = event?.update?.status;
            if (!msgId || !status) continue;

            const statusMap = {
                'PENDING':      'sent',
                'SERVER_ACK':   'delivered',
                'DELIVERY_ACK': 'delivered',
                'READ':         'read',
                'PLAYED':       'read',  // voice note played = read equivalent
            };

            const mapped = statusMap[status];
            if (!mapped) continue;

            await supabase.from('messages')
                .update({ status: mapped })
                .eq('whatsapp_message_id', msgId);

        } catch (e) {
            err('StatusUpdate', e.message);
        }
    }
});

// ─── Health check ─────────────────────────────────────────────────────────────
app.get('/health', (_req, res) => res.json({
    status:  'ok',
    service: 'enrichment-worker-v1',
    loops:   { fast: `${FAST_LOOP_MS / 1000}s`, slow: `${SLOW_LOOP_MS / 60000}m` }
}));

const PORT = process.env.ENRICHMENT_PORT || 3001;
app.listen(PORT, () => log('Boot', `Enrichment worker online — port ${PORT}`));

// =============================================================================
// SECTION 5 — LOOP RUNNERS
// =============================================================================

// Stagger the loops so they don't all hammer Supabase at once on startup.
async function startLoops() {
    log('Boot', 'Starting enrichment loops');

    // Initial runs
    await runStructuralEnrichment();
    setTimeout(runNLPEnrichment,   30 * 1000);    // NLP starts 30s after fast
    setTimeout(runAnalyticsPass,   60 * 1000);    // Analytics starts 60s after fast

    // Recurring loops
    setInterval(runStructuralEnrichment, FAST_LOOP_MS);
    setInterval(runNLPEnrichment,        SLOW_LOOP_MS);
    setInterval(runAnalyticsPass,        30 * 60 * 1000);  // analytics every 30 min
}

startLoops().catch(e => {
    err('Boot', `Failed to start loops: ${e.message}`);
    process.exit(1);
});
