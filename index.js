// =============================================================================
// enrichment-worker.js  —  HeySasa · Conversation Enrichment Worker  v4.2
// =============================================================================
//
// CONTEXT SPLIT & ALL OPTIMIZATIONS UNIFIED:
// 1. Core Profile Layer   -> Persisted stably in `contacts` table.
// 2. Dynamic Activity Log -> Streamed & tracked inside `conversation_enrichment`.
// 3. Billing Guard        -> Atomic `check_and_reserve_balance` & `reconcile_balance` RPCs.
// 4. Usage Multiplier     -> 5x operational scaling factor applied to raw AI costs.
// 5. Token Optimization   -> Structured prompts (Static info -> Catalog -> Profile -> Transcript)
//                            to trigger OpenAI input prefix token caching.
// 6. Real-time Trigger    -> Webhook receipts instantly execute targeted structural checks.
// 7. Dynamic Catalog Match-> Matches rough customer intent names to explicit database Product IDs.
//
// =============================================================================

import { createClient } from '@supabase/supabase-js';
import express           from 'express';
import dotenv            from 'dotenv';
import crypto            from 'crypto';
dotenv.config();

// ─── Config ───────────────────────────────────────────────────────────────────

const SUPABASE_URL      = process.env.SUPABASE_URL;
const SUPABASE_KEY      = process.env.SUPABASE_SERVICE_KEY;
const OPENAI_KEY        = process.env.OPENAI_API_KEY;
const EVOLUTION_URL     = process.env.EVOLUTION_URL     || 'http://localhost:8080';
const EVOLUTION_API_KEY = process.env.EVOLUTION_API_KEY || '';

const FAST_LOOP_MS          = 90  * 1000;           // 90 seconds
const SLOW_LOOP_MS          = 10  * 60 * 1000;      // 10 minutes
const ANALYTICS_LOOP_MS     = 30  * 60 * 1000;      // 30 minutes
const NLP_STALE_HOURS       = 6;
const MAX_TRANSCRIPT_MSGS   = 40;
const FAST_BATCH_SIZE       = 50;
const NLP_BATCH_SIZE        = 30;                   // convos per business per NLP pass

// Prepaid balance configuration
const RESERVE_AMOUNT_USD         = 0.010000;         // Wholesome reserve amount per NLP block pass
const BILLING_MULTIPLIER         = 5.0;              // 5x pricing multiplier for charging customer accounts
const TEXT_INPUT_COST_PER_TOKEN  = 0.000000150;     // gpt-4o-mini baseline input
const TEXT_OUTPUT_COST_PER_TOKEN = 0.000000600;     // gpt-4o-mini baseline output

const supabase = createClient(SUPABASE_URL, SUPABASE_KEY, {
    auth: { persistSession: false }
});

// ─── Logging ──────────────────────────────────────────────────────────────────
const log  = (tag, msg) => console.log( `[${new Date().toISOString()}] [${tag}] ${msg}`);
const warn = (tag, msg) => console.warn(`[${new Date().toISOString()}] [${tag}] ⚠ ${msg}`);
const err  = (tag, msg) => console.error(`[${new Date().toISOString()}] [${tag}] ✗ ${msg}`);

// =============================================================================
// SECTION 1 — USAGE LOGGING & BILLING MANAGEMENT
// =============================================================================

async function logAiUsage(businessId, runId, promptTokens, completionTokens) {
    try {
        // Compute baseline raw API token costs
        const baselineCost = parseFloat((
            promptTokens     * TEXT_INPUT_COST_PER_TOKEN +
            completionTokens * TEXT_OUTPUT_COST_PER_TOKEN
        ).toFixed(6));

        // Apply your 5x operational multiplier to get your billable charge
        const operationalCost = parseFloat((baselineCost * BILLING_MULTIPLIER).toFixed(6));

        await supabase.from('ai_usage_log').insert({
            business_id:        businessId,
            run_id:             runId,
            bot_id:             'enrichment_worker',
            model:              'gpt-4o-mini',
            input_type:         'text',
            prompt_tokens:      promptTokens,
            completion_tokens:  completionTokens,
            total_tokens:       promptTokens + completionTokens,
            estimated_cost_usd: operationalCost,
            created_at:         new Date().toISOString()
        });

        return operationalCost;
    } catch (e) {
        warn('Usage', `Log failed: ${e.message}`);
        return 0;
    }
}

// =============================================================================
// SECTION 2 — STRUCTURAL SIGNALS (FAST LOOP)
// =============================================================================

async function computeReadReceipt(contactId) {
    try {
        const { data: lastOut } = await supabase
            .from('messages')
            .select('id, status, created_at')
            .eq('contact_id', contactId)
            .eq('direction', 'out')
            .order('created_at', { ascending: false })
            .limit(1)
            .maybeSingle();

        if (!lastOut) return 'sent';

        const { count: replyCount } = await supabase
            .from('messages')
            .select('id', { count: 'exact', head: true })
            .eq('contact_id', contactId)
            .eq('direction', 'in')
            .gt('created_at', lastOut.created_at);

        if (replyCount > 0) return 'replied';

        const statusMap = {
            'READ': 'read', 'read': 'read',
            'DELIVERY_ACK': 'delivered', 'SERVER_ACK': 'delivered',
            'delivered': 'delivered',
            'SENT': 'sent', 'PENDING': 'sent', 'sent': 'sent',
        };
        return statusMap[lastOut.status] || 'sent';
    } catch (e) {
        warn('ReadReceipt', `Failed for contact ${contactId}: ${e.message}`);
        return 'sent';
    }
}

async function computeMediaFlags(contactId) {
    const flags = { sent_voice_note: false, sent_media: false, sent_reaction: false };
    try {
        const { data: msgs } = await supabase
            .from('messages')
            .select('type, content')
            .eq('contact_id', contactId)
            .eq('direction', 'in');

        for (const msg of (msgs || [])) {
            const type = msg.type || msg.content?.type;
            if (type === 'voice_note' || type === 'audio')            flags.sent_voice_note = true;
            if (type === 'image' || type === 'video' || type === 'document') flags.sent_media = true;
            if (type === 'reaction')                                  flags.sent_reaction = true;
        }
    } catch (e) {
        warn('MediaFlags', `Failed for contact ${contactId}: ${e.message}`);
    }
    return flags;
}

async function fetchLastSeenOnline(instanceToken, jid, contactId) {
    try {
        if (instanceToken) {
            const res = await fetch(`${EVOLUTION_URL}/chat/findContact/${instanceToken}`, {
                method:  'POST',
                headers: { 'Content-Type': 'application/json', 'apikey': EVOLUTION_API_KEY },
                body:    JSON.stringify({ where: { id: jid } })
            });
            if (res.ok) {
                const data     = await res.json();
                const lastSeen = data?.lastSeen || data?.data?.lastSeen;
                if (lastSeen) {
                    return typeof lastSeen === 'number'
                        ? new Date(lastSeen * 1000).toISOString()
                        : new Date(lastSeen).toISOString();
                }
            }
        }
    } catch (_) { /* fall through */ }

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

function computeIntentScore(contact, readReceipt, mediaFlags, daysSinceLastInbound) {
    if (contact.lead_type === 'personal')                                    return null;
    if (contact.lead_state === 'won')                                        return 99;
    if (contact.lead_state === 'lost' || contact.lead_state === 'do_not_contact') return 0;

    let score = 0;
    const stateBase = { engaged: 55, warm: 40, new: 25, stalled: 18, ghosted: 8 };
    score += stateBase[contact.lead_state] || 20;

    if (readReceipt === 'replied')        score += 20;
    else if (readReceipt === 'read')      score += 10;
    else if (readReceipt === 'delivered') score += 5;

    if (mediaFlags.sent_voice_note) score += 10;
    if (mediaFlags.sent_media)      score += 5;
    if (mediaFlags.sent_reaction)   score += 5;
    if (contact.is_ad_lead)         score += 8;

    const decay = Math.min(30, Math.floor((daysSinceLastInbound || 0) * 2));
    score -= decay;

    return Math.max(1, Math.min(99, Math.round(score)));
}

function deriveLeadQuality(intentScore, leadState) {
    if (leadState === 'won')           return 'hot';
    if (leadState === 'lost')          return 'cold';
    if (intentScore === null)          return null;
    if (intentScore >= 70)             return 'hot';
    if (intentScore >= 40)             return 'warm';
    return 'cold';
}

async function runStructuralEnrichment(targetContactId = null) {
    log('Fast', 'Starting structural enrichment pass');
    let enriched = 0;

    try {
        const { data: businesses } = await supabase
            .from('businesses')
            .select('business_id, ai_config')
            .not('ai_config->whatsapp_status', 'is', null);

        if (!businesses?.length) { log('Fast', 'No connected businesses'); return; }

        for (const biz of businesses) {
            const instanceToken = biz.ai_config?.instance_token || biz.ai_config?.api_key || null;
            const enrichedCutoff = new Date(Date.now() - 30 * 60 * 1000).toISOString();

            let query = supabase
                .from('contacts')
                .select('id, lead_state, lead_type, is_ad_lead, social_id, last_seen, structural_enriched_at')
                .eq('business_id', biz.business_id)
                .neq('lead_type', 'personal');

            // If real-time trigger event targets a specific contact, bypass batch/time cutoff limits
            if (targetContactId) {
                query = query.eq('id', targetContactId);
            } else {
                query = query.or(`structural_enriched_at.is.null,structural_enriched_at.lt.${enrichedCutoff}`)
                             .order('last_seen', { ascending: false })
                             .limit(FAST_BATCH_SIZE);
            }

            const { data: contacts } = await query;
            if (!contacts?.length) continue;

            for (const contact of contacts) {
                try {
                    const daysSince = contact.last_seen
                        ? (Date.now() - new Date(contact.last_seen).getTime()) / 86400000
                        : 90;

                    const [readReceipt, mediaFlags, lastSeenOnline] = await Promise.all([
                        computeReadReceipt(contact.id),
                        computeMediaFlags(contact.id),
                        fetchLastSeenOnline(instanceToken, contact.social_id, contact.id)
                    ]);

                    const intentScore = computeIntentScore(contact, readReceipt, mediaFlags, daysSince);
                    const leadQuality = deriveLeadQuality(intentScore, contact.lead_state);

                    await supabase.from('contacts').update({
                        read_receipt:           readReceipt,
                        last_seen_online:       lastSeenOnline,
                        sent_voice_note:        mediaFlags.sent_voice_note,
                        sent_media:             mediaFlags.sent_media,
                        sent_reaction:          mediaFlags.sent_reaction,
                        intent_score:           intentScore,
                        lead_quality:           leadQuality,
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
// SECTION 3 — NLP ENRICHMENT (SLOW LOOP WITH PROMPT PREFIX TOKEN CACHING)
// =============================================================================

function buildTranscript(messages) {
    return messages
        .slice(-MAX_TRANSCRIPT_MSGS)
        .map(m => {
            const role = m.direction === 'in' ? 'CUSTOMER' : 'BUSINESS';
            const text = m.content?.text || m.type || '';
            const type = m.type !== 'text' ? ` [${m.type}]` : '';
            return `${role}: ${text}${type}`;
        })
        .join('\n');
}

/**
 * Executes GPT extraction.
 * Hierarchy arrangement optimizes input token prefix caching:
 * Top: Immutable system prompts and business rules.
 * Middle: Existing profile states to manage smart data merges.
 * Bottom: Volatile and rapidly shifting transcript string activity.
 */
async function runNLPExtraction(transcript, businessContext, productsCatalog, existingProfileContext) {
    if (!OPENAI_KEY) { warn('NLP', 'OPENAI_API_KEY not set — skipping'); return null; }

    const systemPrompt = `You are an elite sales intelligence system for small businesses in Kenya and East Africa.
Analyse the WhatsApp conversation transcript provided at the end against the static profile baseline metrics.

CRITICAL INSTRUCTIONS FOR DATA CONSERVATION:
1. Review the "CURRENT STABLE PROFILE STATE" carefully.
2. If any field is already populated and remains accurate based on your parsing rules, you MUST echo it back exactly as-is.
3. Only update a field if the fresh conversation highlights clear updates or contradictions (e.g., pipeline progression from 'Awareness' to 'Negotiation').
4. Fill in fields that are currently null if sufficient conversational proof is present. Do not erase manual text updates.

PRODUCT CATALOG MATCHING RULES:
Cross-reference conversation mentions with the "Available Business Products Catalog".
If they talk about an item:
- Match its exact product_id and name if found.
- If no catalog match exists, infer the rough item name they want, use null for product_id, and explicitly flag match_status as "no match".

Return ONLY a valid JSON object matching the architecture layout template. No markdown formatting wraps.

{
  "intent":                 "buying | browsing | support | price_check | referral | unknown",
  "follow_up_urgency":      "hot | warm | cold",
  "quality_score":          integer 1-10,
  "lead_summary":           "one sentence what this lead wants (max 20 words)",
  "customer_intent":        "short CRM phrase (max 8 words)",
  "psychology":             "one sentence buyer psychology",
  "conv_stage":             "Awareness | Consideration | Product interest | Negotiation | Stalled | Closed | Ghosted",
  "vibe_check":             "2 sentences max: what the sales rep should know right now",
  "next_action_plan":       "single most impactful next action (one sentence)",
  "competitor_mentions":    ["string"],
  "objection_tags":         ["price | not_ready | found_elsewhere | needs_more_info | trust_concerns | size_availability"],
  "pre_purchase_questions": ["verbatim questions before buying (max 5)"],
  "product_tags":           ["product categories mentioned"],
  "matched_products":       [
    {
      "product_id": "Exact product ID string from catalog if matched, otherwise null",
      "product_name": "Exact product name from catalog if matched, otherwise write the rough/inferred item name they want",
      "match_status": "matched | no match"
    }
  ],
  "sentiment_score":        number -1.0 to 1.0,
  "price_objection":        boolean
}

Quality scoring guide anchor levels:
  10 — provided execution terms, address details, or closed affirmative confirmation.
  8-9 — clear purchasing signals, price matching, stock availability queries.
  6-7 — active discovery interaction, sustained conversational turns.
  4-5 — idle browsing, single word questions, poor retention curves.
  2-3 — structural network contact, personal dialogue connection.
  1   — spam trigger, structural mistake assignment, system dead weights.`;

    // High-context user tracking assembly blocks organized for strict prefix-cache compliance
    const userPayloadPrompt = `BUSINESS CONTEXT CONFIGURATION:
${businessContext}

AVAILABLE BUSINESS PRODUCTS CATALOG:
${productsCatalog || 'No products registered.'}

CURRENT STABLE PROFILE STATE (Do not overwrite unless explicitly changed or inaccurate):
${JSON.stringify(existingProfileContext, null, 2)}

FRESH TRANSCRIPT STREAM RUNTIME ACTIVITY:
${transcript}`;

    try {
        const res = await fetch('https://api.openai.com/v1/chat/completions', {
            method:  'POST',
            headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${OPENAI_KEY}` },
            body: JSON.stringify({
                model:       'gpt-4o-mini',
                max_tokens:  850,
                temperature: 0.1,
                response_format: { type: 'json_object' },
                messages: [
                    { role: 'system', content: systemPrompt },
                    { role: 'user',   content: userPayloadPrompt }
                ]
            })
        });

        if (!res.ok) { err('NLP', `OpenAI returned ${res.status}`); return null; }

        const body  = await res.json();
        const usage = body.usage || {};
        const raw   = body.choices?.[0]?.message?.content?.trim() || '';
        const clean = raw.replace(/^```json\s*/i, '').replace(/```\s*$/, '').trim();

        return { 
            nlp: JSON.parse(clean), 
            promptTokens: usage.prompt_tokens || 0, 
            completionTokens: usage.completion_tokens || 0 
        };
    } catch (e) {
        err('NLP', `Extraction failed: ${e.message}`);
        return null;
    }
}

async function applyNLPResults(businessId, contactId, conversationId, nlp, runId, promptTokens, completionTokens) {
    if (!nlp) return;

    // First execute billing deduction based on total token logs processing counts
    const chargedCost = await logAiUsage(businessId, runId, promptTokens, completionTokens);
    
    // Atomically execute credit reconciliation changes
    try {
        await supabase.rpc('reconcile_balance', {
            p_business_id:    businessId,
            p_reserve_amount: RESERVE_AMOUNT_USD,
            p_actual_cost:    chargedCost
        });
        log('Billing', `Successfully settled balances for ${businessId}. Charged total: $${chargedCost} USD.`);
    } catch (billingErr) {
        err('Billing', `Reconciliation engine failure: ${billingErr.message}`);
    }

    // 1. conversation_enrichment — Writes analytical real-time stream data (THE ACTIVITY LOG LAYER)
    await supabase.from('conversation_enrichment').upsert({
        conversation_id:        conversationId,
        contact_id:             contactId,
        conv_stage:             nlp.conv_stage             || null,
        next_action_plan:       nlp.next_action_plan       || null,
        competitor_mentions:    nlp.competitor_mentions    || [],
        objection_tags:         nlp.objection_tags         || [],
        pre_purchase_questions: nlp.pre_purchase_questions || [],
        sentiment_score:        nlp.sentiment_score        ?? null,
        price_objection:        nlp.price_objection        || false,
        product_tags:           nlp.product_tags           || [],
        matched_products:       nlp.matched_products       || [],
        last_enriched_at:       new Date().toISOString()
    }, { onConflict: 'conversation_id' });

    // 2. conversations — Only write if field currently missing/null to protect human fine-tuning entries
    const { data: currentConv } = await supabase
        .from('conversations')
        .select('customer_intent, psychology, vibe_check')
        .eq('id', conversationId)
        .single();

    const convUpdate = {};
    if (!currentConv?.customer_intent && nlp.customer_intent) convUpdate.customer_intent = nlp.customer_intent;
    if (!currentConv?.psychology       && nlp.psychology)      convUpdate.psychology       = nlp.psychology;
    if (!currentConv?.vibe_check       && nlp.vibe_check)      convUpdate.vibe_check       = nlp.vibe_check;

    if (Object.keys(convUpdate).length > 0) {
        await supabase.from('conversations').update(convUpdate).eq('id', conversationId);
    }

    // 3. contacts — Cumulative core profile variables layer
    const { data: existingContact } = await supabase
        .from('contacts')
        .select('product_interests, lead_type')
        .eq('id', contactId)
        .single();

    const matchedNames = (nlp.matched_products || []).map(p => p.product_name);
    const mergedInterests = [...new Set([
        ...(existingContact?.product_interests || []),
        ...(nlp.product_tags || []),
        ...matchedNames
    ])];

    const contactUpdate = {
        nlp_enriched_at: new Date().toISOString(),
        ...(nlp.intent           !== undefined && { intent:           nlp.intent           }),
        ...(nlp.follow_up_urgency !== undefined && { follow_up_urgency: nlp.follow_up_urgency }),
        ...(nlp.quality_score    !== undefined && { quality_score:    nlp.quality_score    }),
        ...(nlp.lead_summary     !== undefined && { lead_summary:     nlp.lead_summary     }),
    };
    if (mergedInterests.length > 0) contactUpdate.product_interests = mergedInterests;

    // Promote contact safely from pending_analysis based on AI precision vetting markers
    if (existingContact?.lead_type === 'pending_analysis' || existingContact?.lead_type === 'pending') {
        contactUpdate.lead_type = nlp.quality_score >= 3 ? 'business' : 'junk';
    }

    const safeContactUpdate = Object.fromEntries(
        Object.entries(contactUpdate).filter(([, v]) => v !== null && v !== undefined)
    );
    if (Object.keys(safeContactUpdate).length > 0) {
        await supabase.from('contacts').update(safeContactUpdate).eq('id', contactId);
    }
}

async function runNLPEnrichment(targetBusinessId = null) {
    log('NLP', targetBusinessId ? `Starting targeted NLP pass for ${targetBusinessId}` : 'Starting NLP enrichment pass');
    let processed = 0;

    try {
        let query = supabase.from('businesses').select('business_id, name, description');
        if (targetBusinessId) query = query.eq('business_id', targetBusinessId);
        const { data: businesses } = await query;

        if (!businesses?.length) return;

        for (const biz of businesses) {
            const runId       = crypto.randomUUID();
            const businessCtx = `Business: ${biz.name || 'unknown'}. ${biz.description || ''}`.trim();
            const staleCutoff = new Date(Date.now() - NLP_STALE_HOURS * 3600000).toISOString();

            // Run atomic balance tracking lookup validation before making AI extraction requests
            const { data: hasFunds, error: rpcErr } = await supabase.rpc('check_and_reserve_balance', {
                p_business_id:    biz.business_id,
                p_reserve_amount: RESERVE_AMOUNT_USD
            });

            if (rpcErr || !hasFunds) {
                warn('Billing', `Skipping pipeline loop for ${biz.business_id}: Insufficient balance or account tracking error.`);
                continue;
            }

            // Fetch product catalog array records to inject context into match parameters
            const { data: products } = await supabase
                .from('products')
                .select('id, name')
                .eq('business_id', biz.business_id);

            const productsCatalog = (products || []).map(p => `- ID: ${p.id} | Name: ${p.name}`).join('\n');

            const { data: conversations } = await supabase
                .from('conversations')
                .select(`
                    id, contact_id, last_user_message_at, customer_intent, psychology, vibe_check,
                    conversation_enrichment ( last_enriched_at, conv_stage, next_action_plan ),
                    contacts ( intent, follow_up_urgency, quality_score, lead_summary )
                `)
                .eq('business_id', biz.business_id)
                .not('last_user_message_at', 'is', null)
                .order('last_user_message_at', { ascending: false })
                .limit(NLP_BATCH_SIZE);

            if (!conversations?.length) {
                // Release the token reservation safely if there are no items to process
                await supabase.rpc('reconcile_balance', {
                    p_business_id:    biz.business_id,
                    p_reserve_amount: RESERVE_AMOUNT_USD,
                    p_actual_cost:    0
                });
                continue;
            }

            for (const conv of conversations) {
                try {
                    const lastEnriched = conv.conversation_enrichment?.[0]?.last_enriched_at;
                    const lastMsg      = conv.last_user_message_at;

                    if (lastEnriched && lastEnriched > staleCutoff) {
                        if (!lastMsg || lastMsg <= lastEnriched) continue;
                    }

                    const { data: messages } = await supabase
                        .from('messages')
                        .select('direction, type, content, created_at')
                        .eq('conversation_id', conv.id)
                        .order('created_at', { ascending: true });

                    if (!messages?.length) continue;

                    const inboundCount = messages.filter(m => m.direction === 'in').length;
                    if (inboundCount < 3) continue; 

                    // Assemble the stable baseline map object to pass down as context
                    const existingProfileContext = {
                        intent: conv.contacts?.intent || null,
                        follow_up_urgency: conv.contacts?.follow_up_urgency || null,
                        quality_score: conv.contacts?.quality_score || null,
                        lead_summary: conv.contacts?.lead_summary || null,
                        customer_intent: conv.customer_intent || null,
                        psychology: conv.psychology || null,
                        vibe_check: conv.vibe_check || null,
                        conv_stage: conv.conversation_enrichment?.[0]?.conv_stage || null,
                        next_action_plan: conv.conversation_enrichment?.[0]?.next_action_plan || null
                    };

                    const transcript = buildTranscript(messages);
                    log('NLP', `${biz.business_id}: parsing conv ${conv.id} (${inboundCount} inbound turns)`);

                    const result = await runNLPExtraction(transcript, businessCtx, productsCatalog, existingProfileContext);
                    if (!result) continue;

                    await applyNLPResults(
                        biz.business_id, 
                        conv.contact_id, 
                        conv.id, 
                        result.nlp, 
                        runId, 
                        result.promptTokens, 
                        result.completionTokens
                    );
                    processed++;

                    await new Promise(r => setTimeout(r, 300)); 
                } catch (e) {
                    err('NLP', `Conv ${conv.id}: ${e.message}`);
                }
            }
        }

        log('NLP', `NLP pass complete — ${processed} conversations enriched`);
    } catch (e) {
        err('NLP', `Pass failed: ${e.message}`);
    }
}

// =============================================================================
// SECTION 4 — ANALYTICS AGGREGATION
// =============================================================================

async function runAnalyticsAggregation(businessId) {
    log('Analytics', `Aggregating for ${businessId}`);
    try {
        const { data: convIds } = await supabase
            .from('conversations')
            .select('id')
            .eq('business_id', businessId);

        if (!convIds?.length) return;

        const { data: enrichmentRows } = await supabase
            .from('conversation_enrichment')
            .select('competitor_mentions, objection_tags, pre_purchase_questions, sentiment_score, last_enriched_at')
            .in('conversation_id', convIds.map(c => c.id));

        if (!enrichmentRows?.length) return;

        const compCounts = {};
        for (const row of enrichmentRows) {
            for (const comp of (row.competitor_mentions || [])) {
                compCounts[comp] = (compCounts[comp] || 0) + 1;
            }
        }
        const competitorMentions = Object.entries(compCounts)
            .sort((a, b) => b[1] - a[1]).slice(0, 6)
            .map(([name, count]) => ({ name, count, context: 'comparison' }));

        const objectionLabels = {
            price:             'Price too high',
            not_ready:         'Not ready yet',
            found_elsewhere:   'Found elsewhere',
            needs_more_info:   'Needs more info',
            trust_concerns:    'Trust concerns',
            size_availability: 'Size / availability'
        };
        const objColors = {
            price:             '#ef4444',
            not_ready:         '#f97316',
            found_elsewhere:   '#eab308',
            needs_more_info:   '#3b82f6',
            trust_concerns:    '#8b5cf6',
            size_availability: '#06b6d4'
        };
        const objCounts = {};
        for (const row of enrichmentRows) {
            for (const tag of (row.objection_tags || [])) {
                objCounts[tag] = (objCounts[tag] || 0) + 1;
            }
        }
        const totalObj  = Object.values(objCounts).reduce((s, n) => s + n, 0) || 1;
        const objections = Object.entries(objCounts)
            .sort((a, b) => b[1] - a[1]).slice(0, 6)
            .map(([tag, count]) => ({
                label: objectionLabels[tag] || tag,
                count,
                pct:   Math.round(count / totalObj * 100),
                color: objColors[tag] || '#94a3b8'
            }));

        const qCounts = {};
        for (const row of enrichmentRows) {
            for (const q of (row.pre_purchase_questions || [])) {
                if (!q?.trim()) continue;
                const key = q.trim().toLowerCase();
                if (!qCounts[key]) qCounts[key] = { question: q.trim(), count: 0 };
                qCounts[key].count++;
            }
        }
        const totalQ     = enrichmentRows.length || 1;
        const topQuestions = Object.values(qCounts)
            .sort((a, b) => b.count - a.count).slice(0, 6)
            .map(q => ({ ...q, pct: Math.round(q.count / totalQ * 100) }));

        const now = new Date();
        const sentimentTrend = Array.from({ length: 8 }, (_, i) => {
            const weekStart = new Date(now);
            weekStart.setDate(weekStart.getDate() - (7 - i) * 7);
            const weekEnd = new Date(weekStart);
            weekEnd.setDate(weekEnd.getDate() + 7);

            const weekRows = enrichmentRows.filter(r => {
                if (!r.last_enriched_at || r.sentiment_score === null) return false;
                const d = new Date(r.last_enriched_at);
                return d >= weekStart && d < weekEnd;
            });

            return {
                week:  `W${i + 1}`,
                score: weekRows.length > 0
                    ? weekRows.reduce((s, r) => s + r.sentiment_score, 0) / weekRows.length
                    : null
            };
        });
        let lastValid = 0.5;
        for (const w of sentimentTrend) {
            if (w.score !== null) lastValid = w.score;
            else w.score = lastValid;
        }

        const { data: readStats } = await supabase
            .from('contacts')
            .select('read_receipt')
            .eq('business_id', businessId)
            .in('lead_type', ['business', 'unknown']);

        const rrCounts = { sent: 0, delivered: 0, read: 0, replied: 0 };
        for (const c of (readStats || [])) {
            const rr = c.read_receipt || 'sent';
            if      (rr === 'replied')   { rrCounts.sent++; rrCounts.delivered++; rrCounts.read++; rrCounts.replied++; }
            else if (rr === 'read')      { rrCounts.sent++; rrCounts.delivered++; rrCounts.read++; }
            else if (rr === 'delivered') { rrCounts.sent++; rrCounts.delivered++; }
            else                          { rrCounts.sent++; }
        }

        const { data: intentMsgs } = await supabase
            .from('messages')
            .select('created_at')
            .eq('business_id', businessId)
            .eq('direction', 'in')
            .gte('created_at', new Date(Date.now() - 30 * 86400000).toISOString());

        const hourBuckets = Array(24).fill(0);
        const dayBuckets  = Array(7).fill(0);
        const dayNames    = ['Sunday','Monday','Tuesday','Wednesday','Thursday','Friday','Saturday'];
        for (const m of (intentMsgs || [])) {
            const d = new Date(m.created_at);
            hourBuckets[d.getHours()]++;
            dayBuckets[d.getDay()]++;
        }

        await supabase.from('business_analytics_cache').upsert({
            business_id:         businessId,
            competitor_mentions: competitorMentions,
            objections:          objections,
            top_questions:       topQuestions,
            sentiment_trend:     sentimentTrend,
            read_receipts:       rrCounts,
            intent_peak_hour:    hourBuckets.indexOf(Math.max(...hourBuckets)),
            intent_peak_day:     dayNames[dayBuckets.indexOf(Math.max(...dayBuckets))],
            updated_at:          new Date().toISOString()
        }, { onConflict: 'business_id' });

        log('Analytics', `✓ Cache written for ${businessId}`);
    } catch (e) {
        err('Analytics', `Failed for ${businessId}: ${e.message}`);
    }
}

async function runAnalyticsPass() {
    log('Analytics', 'Starting analytics aggregation pass');
    try {
        const { data: businesses } = await supabase.from('businesses').select('business_id');
        for (const biz of (businesses || [])) {
            await runAnalyticsAggregation(biz.business_id);
            await new Promise(r => setTimeout(r, 200));
        }
    } catch (e) {
        err('Analytics', `Pass failed: ${e.message}`);
    }
}

// =============================================================================
// SECTION 5 — HTTP SERVER
// =============================================================================

const httpApp = express();
httpApp.use(express.json({ limit: '5mb' }));

// ─── POST /status-update — Receives message.update events ────────────────────
httpApp.post('/status-update', async (req, res) => {
    res.status(200).send('OK'); 

    const events = Array.isArray(req.body?.data)
        ? req.body.data
        : [req.body?.data].filter(Boolean);

    const statusMap = {
        'PENDING':      'sent',
        'SERVER_ACK':   'delivered',
        'DELIVERY_ACK': 'delivered',
        'READ':         'read',
        'PLAYED':       'read',
    };

    for (const event of events) {
        try {
            const msgId  = event?.key?.id;
            const status = event?.update?.status;
            if (!msgId || !status) continue;
            const mapped = statusMap[status];
            if (!mapped) continue;

            const { data: matchedMsg } = await supabase.from('messages')
                .update({ status: mapped })
                .eq('whatsapp_message_id', msgId)
                .select('contact_id')
                .maybeSingle();

            // REAL-TIME SIGNAL TRIGGER: Instantly run structural loops for the active targeted contact row
            if (matchedMsg?.contact_id) {
                runStructuralEnrichment(matchedMsg.contact_id).catch(e => 
                    err('WebhookTrigger', `Realtime structural update failed: ${e.message}`)
                );
            }
        } catch (e) {
            err('StatusUpdate', e.message);
        }
    }
});

// ─── POST /enrich — Triggered automatically after a lead activation event ────
httpApp.post('/enrich', async (req, res) => {
    const { business_id } = req.body || {};
    if (!business_id) return res.status(400).json({ error: 'business_id required' });

    res.json({ status: 'queued', business_id });

    runStructuralEnrichment().catch(e => err('Trigger', `Structural: ${e.message}`));

    setTimeout(() => {
        runNLPEnrichment(business_id).catch(e => err('Trigger', `NLP: ${e.message}`));
    }, 5000); 
});

// ─── POST /enrich/refresh/:business_id — Force full re-enrichment ─────────────
httpApp.post('/enrich/refresh/:business_id', async (req, res) => {
    const { business_id } = req.params;
    res.json({ status: 'queued', business_id, force: true });
    runNLPEnrichment(business_id).catch(e => err('Refresh', e.message));
});

// ─── GET /health ──────────────────────────────────────────────────────────────
httpApp.get('/health', (_req, res) => res.json({
    status:  'ok',
    service: 'enrichment-worker-v4.2',
    loops: {
        fast:      `${FAST_LOOP_MS / 1000}s`,
        slow:      `${SLOW_LOOP_MS / 60000}m`,
        analytics: `${ANALYTICS_LOOP_MS / 60000}m`
    }
}));

const PORT = process.env.ENRICHMENT_PORT || 3001;
httpApp.listen(PORT, () => log('Boot', `Enrichment worker online — port ${PORT}`));

// =============================================================================
// SECTION 6 — LOOP RUNNERS
// =============================================================================

async function startLoops() {
    log('Boot', 'Starting enrichment loops');

    await runStructuralEnrichment();                                
    setTimeout(runNLPEnrichment,     30 * 1000);                   
    setTimeout(runAnalyticsPass,     60 * 1000);                   

    setInterval(runStructuralEnrichment, FAST_LOOP_MS);
    setInterval(runNLPEnrichment,        SLOW_LOOP_MS);
    setInterval(runAnalyticsPass,        ANALYTICS_LOOP_MS);
}

startLoops().catch(e => {
    err('Boot', `Failed to start loops: ${e.message}`);
    process.exit(1);
});
