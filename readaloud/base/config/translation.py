"""Translation settings.

``TranslationSettings`` is the old app's section, unchanged. The new translate stage reads
``translate_stage`` (chunking, coverage checks, retries) and the model profile it names in
``translation_models`` (everything model-specific: id, quantization, prompt template,
sampling, token-block list, chunk size). Nothing outside a profile is tied to a model.
"""

from __future__ import annotations

from pydantic import BaseModel, Field


class TranslationSettings(BaseModel):
    """Old app's ``translation`` section (HF reference translator)."""
    model_path: str = "Qwen/Qwen2.5-7B-Instruct"
    max_new_tokens: int = 4096
    temperature: float = 0.3
    device: str = "cuda"
    system_prompt: str | None = None   # None = the old app's built-in prompt


class Sampling(BaseModel):
    temperature: float = 0.3
    top_p: float = 0.9
    top_k: int | None = 20
    repetition_penalty: float = 1.15   # decision 10: 1.15, not 1.05
    max_new_tokens: int = 4096


class TokenBlock(BaseModel):
    """Tokens the engine may never emit. ``cjk`` blocks every vocabulary token containing
    a CJK character (needs an engine with ``supports_token_block``)."""
    cjk: bool = True
    extra: list[str] = []


class ModelProfile(BaseModel):
    engine: str                          # adapter id: 'vllm', 'hf'
    model_id: str
    quantization: str | None = None
    prompt_template: str = "numbered_v1"
    sampling: Sampling = Sampling()
    token_block: TokenBlock = TokenBlock()
    chunk_chars: int = 800               # Alan's numbered chunks: <= 800 characters per batch


# Ads and page navigation that novel sites put into the text, in traditional and simplified characters. Matched inside one
# paragraph (core/stages/source_text.py). What could also be part of a story only counts as a whole paragraph (``^...$``)
# or after a finished sentence at the paragraph's end. The author's own notes are not junk.
SITE_JUNK = [
    # "read on our site": notices in brackets, and the lines around them
    r"【(?:更新的章[節节]最完整|[請请][記记]住我[們们]的域名|麻[煩烦]您[動动][動动]手指)[^】]*】",
    r"【[,，]?[無无][錯错]章[節节][閱阅][讀读]】",
    r"[●▲◆【][,，]?[^●▲◆】\s]{6}\s?搜[索尋寻][●▲◆】]",
    r"(?:一秒[記记]住)?【[^】]*】[，,]精彩[無无][彈弹]窗免[費费][閱阅][讀读][！!]?",
    r"(?:♂?小÷[說说]◎[網网]】[，,])+",
    r"[（(]由[於于][緩缓]存原因[，,][請请]用[戶户]直接[瀏浏][覽览]器[訪访][問问][網网]站[^）)]*[）)]",
    r"[網网]站[轉转][碼码][內内]容不完整.*[歡欢]迎您[！!]*",
    r"[溫温]馨提示[：:]按回[車车].*[繼继][續续]。?",
    r"[（(]看完[記记]得收藏[書书][簽签籤]方便下次[閱阅][讀读][！!]?[）)]",
    r"本章未完[，,](?:[請请]翻[頁页]|[點点][擊击]下一[頁页][繼继][續续])",
    r"[愛爱][讀读]免[費费]app(?:更新最快|[無无][廣广]告).*",
    r"手[機机]用[戶户][請请]到[\w.]*[閱阅][讀读]。?",
    # site names and slogans dropped into the text
    r"レ?www\.siluke\.com思路客レ?",
    r"仟[仟韆千][尛仦]哾|看[書书][菈溂]|琇[書书]?[網网蛧]",
    r"(?:百[書书]屋)?(?:[（(]全文字[電电]子[書书]免[費费]下[載载][）)]|全文字[無无][廣广]告)",
    r"器[:：][無无][廣广]告、全文字、更",
    r"全本小[說说][網网][（(][）)]",
    r"(?:豆腐小[說说][無无][彈弹]窗www\.\w+\.cc)?奇[無无][彈弹]窗qi|豆腐小[說说][無无][彈弹]窗www\.\w+\.cc",
    r"「?域名[請请]大家熟知」?",
    r"「?(?:百度)?[貼贴]吧[啟启]航冇?文字」?",
    r"(?<=[。！？…」”])(?:新[筆笔]趣[閣阁]|第一文[學学][網网]|360文[學学][網网]|89[閱阅][讀读][網网]|看[書书]喇|中文[網网])$",
    # whole paragraphs
    r"^中文[網网]$",
    r"^[^，。]{0,12}[，,]最快更新[^，。]{0,20}[！!]$",
    r"^最快更新(?:[無无][錯错])?[閱阅][讀读][，,][請请][訪访][問问].*$",
    r"^手[機机][請请][訪访][問问][：:].*$",
    r"^[1一]秒[記记]住[網网][：:].*$",
    r"^天才一秒[記记]住本站地址.*$",
    r"^#每次出[現现][驗验][證证].*$",
    r"^更新最快上\w*$",
    r"^ADVERTISEMENT$",
]


class TranslateStageSettings(BaseModel):
    """How the translate stage uses whichever profile is active (decision 10: Alan's
    numbered chunks and retries, repetition penalty 1.15, CJK token block)."""
    model_profile: str = ""                  # key into translation_models; '' = not configured
    numbered_chunks: bool = True
    min_words_per_cjk: float = 0.3           # a block below this is "too short" ...
    min_cjk_for_length_check: int = 40       # ... when its source has at least this many CJK chars
    retry_temperatures: list[float] = [0.3, 0.9]   # per-block retries, in order
    rejoin_cut_paragraphs: bool = True       # put paragraphs cut in mid-sentence back together first (core/stages/rejoin.py)
    source_junk: list[str] = SITE_JUNK       # regular expressions for the sites' ads and page navigation, left out
    stop_points_after: float = Field(0.5, ge=0, le=1)   # a stop point counts after this share of a chapter (core/stages/stop_points.py)
    cut_style_share: float = 0.15            # more unpunctuated endings than this share is the author's style, not cuts
    log_guesses: bool = True                 # keep the words the token block made the model guess, as candidates for the glossary
    convert_traditional: bool = True         # OpenCC t2s before translating (funs.me serves Traditional)
