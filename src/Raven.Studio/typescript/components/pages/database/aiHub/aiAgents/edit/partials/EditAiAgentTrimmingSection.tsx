import { FormDurationPicker, FormGroup, FormInput, FormLabel, FormSwitch, FormErrorIcon } from "components/common/Form";
import { useFormContext, useWatch } from "react-hook-form";
import { AiAgentTrimmingMethod, EditAiAgentFormData } from "../utils/editAiAgentValidation";
import ClickableCard from "components/common/ClickableCard";
import Button from "react-bootstrap/Button";
import PopoverWithHoverWrapper from "components/common/PopoverWithHoverWrapper";
import { Icon } from "components/common/Icon";
import useBoolean from "components/hooks/useBoolean";
import CollapseButton from "components/common/CollapseButton";
import Collapse from "react-bootstrap/Collapse";
import { useStudioTranslation } from "hooks/useStudioTranslation";
import { StudioTrans } from "components/common/i18n/StudioTrans";
import Accordion from "react-bootstrap/Accordion";
import AccordionButton from "react-bootstrap/AccordionButton";
import configurationConstants from "configuration";

export default function EditAiAgentTrimmingSection() {
    const t = useStudioTranslation("editAiAgent");
    const { control, setValue } = useFormContext<EditAiAgentFormData>();

    const formValues = useWatch({
        control,
    });

    const { value: isPanelOpen, setValue: setIsPanelOpen, toggle: toggleIsPanelOpen } = useBoolean(true);

    const handleSetTrimmingMethod = (method: AiAgentTrimmingMethod) => {
        if (formValues.trimming.method === method) {
            setValue("trimming.method", null);
        } else {
            setValue("trimming.method", method);
        }
    };

    return (
        <>
            <div className="hstack mt-3">
                <h3 className="m-0">
                    {t("trimming.heading")}
                    <PopoverWithHoverWrapper
                        message={
                            <StudioTrans
                                ns="editAiAgent"
                                i18nKey="trimming.headingInfo"
                                components={{ br: <br />, code: <code /> }}
                            />
                        }
                    >
                        <Icon icon="info-new" />
                    </PopoverWithHoverWrapper>
                </h3>
                <FormErrorIcon control={control} paths={["trimming"]} onError={() => setIsPanelOpen(true)} />
                <CollapseButton isExpanded={isPanelOpen} toggle={toggleIsPanelOpen} />
            </div>
            <div className="mb-1">{t("trimming.description")}</div>
            <Collapse in={isPanelOpen} mountOnEnter unmountOnExit>
                <div>
                    <div className="panel-bg-1 p-3 rounded-2 border border-secondary">
                        <FormGroup>
                            <FormLabel className="hstack justify-content-between">
                                <div>{t("trimming.methodLabel")}</div>
                                {formValues.trimming.method != null && (
                                    <Button variant="link" size="sm" onClick={() => setValue("trimming.method", null)}>
                                        {t("trimming.clearSelection")}
                                    </Button>
                                )}
                            </FormLabel>
                            <div className="d-flex">
                                <ClickableCard
                                    icon="tasks-list"
                                    title={t("trimming.summarizeTitle")}
                                    description={t("trimming.summarizeDescription")}
                                    className="flex-grow-1"
                                    isSelected={formValues.trimming.method === "Tokens"}
                                    onClick={() => handleSetTrimmingMethod("Tokens")}
                                />
                                {/* maybe add it in RC2
                        <ClickableCard
                            icon="collapse-vertical"
                            title="Truncate chat"
                            description="Remove older messages when the number of chat messages exceeds the configured maximum."
                            className="w-50"
                            isSelected={formValues.trimming.method === "Truncate"}
                            onClick={() => handleSetTrimmingMethod("Truncate")}
                        /> */}
                            </div>
                        </FormGroup>
                        {formValues.trimming.method === "Tokens" && <TokensFields />}
                        {/* {formValues.trimming.method === "Truncate" && <TruncateFields />} */}
                    </div>
                </div>
            </Collapse>
        </>
    );
}

function TokensFields() {
    const t = useStudioTranslation("editAiAgent");
    const { control } = useFormContext<EditAiAgentFormData>();

    return (
        <>
            <FormGroup>
                <FormLabel>
                    {t("trimming.maxTokensBefore")}
                    <PopoverWithHoverWrapper message={t("trimming.maxTokensBeforeInfo")}>
                        <Icon icon="info-new" />
                    </PopoverWithHoverWrapper>
                </FormLabel>
                <FormInput
                    type="number"
                    control={control}
                    name="trimming.maxTokensBeforeSummarization"
                    placeholder={t("trimming.defaultPlaceholder", { value: defaultMaxTokensBeforeSummarization })}
                />
            </FormGroup>
            <FormGroup>
                <FormLabel>
                    {t("trimming.maxTokensAfter")}
                    <PopoverWithHoverWrapper
                        message={
                            <StudioTrans
                                ns="editAiAgent"
                                i18nKey="trimming.maxTokensAfterInfo"
                                components={{ br: <br /> }}
                            />
                        }
                    >
                        <Icon icon="info-new" />
                    </PopoverWithHoverWrapper>
                </FormLabel>
                <FormInput
                    type="number"
                    control={control}
                    name="trimming.maxTokensAfterSummarization"
                    placeholder={t("trimming.defaultPlaceholder", { value: defaultMaxTokensAfterSummarization })}
                />
            </FormGroup>
            <HistoryFields />
            <SummarizationPromptsFields />
        </>
    );
}

function SummarizationPromptsFields() {
    return (
        <Accordion className="mt-3">
            <Accordion.Item eventKey="advanced-settings" className="border border-secondary rounded-2 panel-bg-2">
                <Accordion.Header
                    as={() => <AccordionButton className="rounded-2 panel-bg-2">Advanced settings</AccordionButton>}
                ></Accordion.Header>
                <Accordion.Body className="pt-0">
                    <hr className="my-0 mb-2" />
                    <SummarizationTextField
                        name="trimming.summarizationTaskBeginningPrompt"
                        label="Summarization beginning prompt"
                        description="The instruction the agent places before the conversation messages in the summarization request. The agent appends the conversation's original system prompt to this instruction. Use this field to set the summary's structure, tone, and level of detail."
                        configurationKey={configurationConstants.ai.summarizationTaskBeginningPrompt}
                        rows={6}
                    />
                    <SummarizationTextField
                        name="trimming.summarizationTaskEndPrompt"
                        label="Summarization end prompt"
                        description="The prompt that asks the LLM to write the summary. The agent places this prompt after the conversation messages in the summarization request."
                        configurationKey={configurationConstants.ai.summarizationTaskEndPrompt}
                        rows={4}
                    />
                    <SummarizationTextField
                        name="trimming.summarizationResultPrefix"
                        label="Summary prefix"
                        description="The text the agent adds to the start of the generated summary. The summary replaces the earlier messages in the LLM's context."
                        configurationKey={configurationConstants.ai.summarizationResultPrefix}
                        marginClass="mb-0"
                    />
                </Accordion.Body>
            </Accordion.Item>
        </Accordion>
    );
}

interface SummarizationTextFieldProps {
    name: `trimming.${"summarizationTaskBeginningPrompt" | "summarizationTaskEndPrompt" | "summarizationResultPrefix"}`;
    label: string;
    description: string;
    configurationKey: string;
    rows?: number;
    marginClass?: string;
}

function SummarizationTextField({
    name,
    label,
    description,
    configurationKey,
    rows,
    marginClass,
}: SummarizationTextFieldProps) {
    const { control } = useFormContext<EditAiAgentFormData>();

    return (
        <FormGroup marginClass={marginClass}>
            <FormLabel>
                {label}
                <PopoverWithHoverWrapper
                    message={
                        <>
                            {description}
                            <br />
                            <br />
                            Leave this field blank to copy the current value of{" "}
                            <code className="text-break">{configurationKey}</code> into this agent&apos;s settings when
                            you save.
                        </>
                    }
                >
                    <Icon icon="info-new" />
                </PopoverWithHoverWrapper>
            </FormLabel>
            {rows ? (
                <FormInput
                    type="textarea"
                    as="textarea"
                    control={control}
                    name={name}
                    placeholder={CONFIGURATION_DEFAULT_PLACEHOLDER}
                    rows={rows}
                />
            ) : (
                <FormInput type="text" control={control} name={name} placeholder={CONFIGURATION_DEFAULT_PLACEHOLDER} />
            )}
        </FormGroup>
    );
}

// function TruncateFields() {
//     const { control } = useFormContext<EditAiAgentFormData>();

//     return (
//         <>
//             <FormGroup>
//                 <FormLabel>
//                     Messages length before truncate
//                     <PopoverWithHoverWrapper message="Truncation is triggered when this number of messages is exceeded.">
//                         <Icon icon="info-new" />
//                     </PopoverWithHoverWrapper>
//                 </FormLabel>
//                 <FormInput
//                     type="number"
//                     control={control}
//                     name="trimming.messagesLengthBeforeTruncate"
//                     placeholder={`Default (${defaultMessagesLengthBeforeTruncate})`}
//                 />
//             </FormGroup>
//             <FormGroup>
//                 <FormLabel>
//                     Messages length after truncate
//                     <PopoverWithHoverWrapper
//                         message={
//                             <>
//                                 The number of most recent messages to keep after truncation.
//                                 <br />
//                                 Older messages beyond this number will be discarded.
//                             </>
//                         }
//                     >
//                         <Icon icon="info-new" />
//                     </PopoverWithHoverWrapper>
//                 </FormLabel>
//                 <FormInput
//                     type="number"
//                     control={control}
//                     name="trimming.messagesLengthAfterTruncate"
//                     placeholder={`Default (${defaultMessagesLengthAfterTruncate})`}
//                 />
//             </FormGroup>
//             <HistoryFields />
//         </>
//     );
// }

function HistoryFields() {
    const t = useStudioTranslation("editAiAgent");
    const { control } = useFormContext<EditAiAgentFormData>();

    const formValues = useWatch({
        control,
    });

    return (
        <>
            <FormGroup marginClass="mb-0">
                <FormSwitch control={control} name="trimming.isEnableHistory">
                    {t("trimming.enableHistory")}
                    <PopoverWithHoverWrapper
                        message={
                            <StudioTrans
                                ns="editAiAgent"
                                i18nKey="trimming.enableHistoryInfo"
                                components={{ code: <code /> }}
                            />
                        }
                    >
                        <Icon icon="info-new" />
                    </PopoverWithHoverWrapper>
                </FormSwitch>
            </FormGroup>
            {formValues.trimming.isEnableHistory && (
                <FormGroup marginClass="mt-1">
                    <FormSwitch control={control} name="trimming.isSetHistoryExpiration">
                        {t("trimming.setHistoryExpiration")}
                        <PopoverWithHoverWrapper message={t("trimming.setHistoryExpirationInfo")}>
                            <Icon icon="info-new" />
                        </PopoverWithHoverWrapper>
                    </FormSwitch>
                    {formValues.trimming.isSetHistoryExpiration && (
                        <FormDurationPicker
                            control={control}
                            name="trimming.historyExpirationInSeconds"
                            aria-label="History expiration"
                        />
                    )}
                </FormGroup>
            )}
        </>
    );
}

// const defaultMessagesLengthBeforeTruncate = 500;
// const defaultMessagesLengthAfterTruncate = defaultMessagesLengthBeforeTruncate / 2;
const defaultMaxTokensBeforeSummarization = 32 * 1024;
const defaultMaxTokensAfterSummarization = 1024;
const CONFIGURATION_DEFAULT_PLACEHOLDER = "Default (from the configuration)";
