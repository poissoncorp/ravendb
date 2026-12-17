import { Icon } from "components/common/Icon";
import { CreateDatabaseRegularFormData } from "../createDatabaseRegularValidation";
import { useEffect } from "react";
import { useFormContext, useWatch } from "react-hook-form";
import Table from "react-bootstrap/Table";
import { FormLabel, FormSelect } from "components/common/Form";
import { OptionWithIcon, SelectOptionWithIcon, SingleValueWithIcon } from "components/common/select/Select";
import { Checkbox } from "components/common/Checkbox";
import { NodeSet, NodeSetItem, NodeSetLabel, NodeSetList } from "components/common/NodeSet";
import { useAppSelector } from "components/store";
import { clusterSelectors } from "components/common/shell/clusterSlice";
import OverlayTrigger from "components/common/OverlayTriggerWithMotion";
import Tooltip from "react-bootstrap/Tooltip";
import { useStudioTranslation } from "hooks/useStudioTranslation";
import { StudioTrans } from "components/common/i18n/StudioTrans";
import type { StudioTranslate } from "common/i18n/resources";

// TODO Add Auto fill button

export default function CreateDatabaseRegularStepNodeSelection() {
    const t = useStudioTranslation("databases");
    const { control, setValue, formState } = useFormContext<CreateDatabaseRegularFormData>();
    const {
        replicationAndShardingStep: { isSharded, shardsCount, replicationFactor },
        manualNodeSelectionStep: { nodes: manualNodes },
    } = useWatch({
        control,
    });

    const shardNumbers = new Array(shardsCount).fill(0).map((_, i) => i);
    const replicationNumbers = new Array(replicationFactor).fill(0).map((_, i) => i);

    const availableNodeTags = useAppSelector(clusterSelectors.allNodeTags);
    const nodeOptions = getNodeOptions(availableNodeTags, t);

    const isSelectAllNodesIndeterminate = manualNodes.length > 0 && manualNodes.length < availableNodeTags.length;
    const isSelectedAllNodes = manualNodes.length === availableNodeTags.length;

    const nodesError = formState.errors.manualNodeSelectionStep?.nodes?.message;
    const shardsError = formState.errors.manualNodeSelectionStep?.shards?.message;

    const toggleNodeTag = (nodeTag: string) => {
        if (manualNodes.includes(nodeTag)) {
            setValue(
                "manualNodeSelectionStep.nodes",
                manualNodes.filter((x) => x !== nodeTag)
            );
        } else {
            setValue("manualNodeSelectionStep.nodes", [...manualNodes, nodeTag]);
        }
    };

    const toggleAllNodeTags = () => {
        if (manualNodes.length === 0) {
            setValue("manualNodeSelectionStep.nodes", availableNodeTags);
        } else {
            setValue("manualNodeSelectionStep.nodes", []);
        }
    };

    useEffect(() => {
        if (!isSharded && manualNodes.length > 0) {
            setValue("replicationAndShardingStep.replicationFactor", manualNodes.length);
        }
    }, [isSharded, manualNodes.length, setValue]);

    const getShardError = (shardNumber: number) =>
        formState.errors.manualNodeSelectionStep?.shards?.[shardNumber]?.message;

    return (
        <div className="text-center">
            <h2 className="text-center">{t("createDatabase.manualNodeSelection.title")}</h2>

            {isSharded && (
                <Table bordered>
                    <thead>
                        <tr>
                            {shardsCount > 1 && <th />}
                            {replicationNumbers.map((replicationNumber) => (
                                <th key={replicationNumber}>
                                    <StudioTrans
                                        ns="databases"
                                        i18nKey="createDatabase.manualNodeSelection.replica"
                                        options={{ number: replicationNumber + 1 }}
                                        components={{ strong: <strong /> }}
                                    />
                                </th>
                            ))}
                            <th></th>
                        </tr>
                    </thead>

                    <tbody>
                        {shardNumbers.map((shardNumber) => (
                            <tr key={shardNumber}>
                                {shardsCount > 1 && (
                                    <th scope="row">
                                        <Icon icon="shard" color="shard" margin="m-0" /> {shardNumber}
                                    </th>
                                )}

                                {replicationNumbers.map((replicationNumber) => (
                                    <td key={`${shardNumber}-${replicationNumber}`} className="p-0">
                                        <FormSelect
                                            control={control}
                                            name={`manualNodeSelectionStep.shards.${shardNumber}.${replicationNumber}`}
                                            options={nodeOptions}
                                            isSearchable={false}
                                            components={{
                                                Option: OptionWithIcon,
                                                SingleValue: SingleValueWithIcon,
                                            }}
                                            defaultValue={null}
                                        ></FormSelect>
                                    </td>
                                ))}
                                <td className="px-0" id={"nodeSelectionWarning" + shardNumber}>
                                    {getShardError(shardNumber) && (
                                        <OverlayTrigger
                                            overlay={
                                                <Tooltip id={"nodeSelectionWarning" + shardNumber}>
                                                    {getShardError(shardNumber)}
                                                </Tooltip>
                                            }
                                        >
                                            <div className="d-inline-block">
                                                <Icon icon="warning" color="danger" margin="m-0" />
                                            </div>
                                        </OverlayTrigger>
                                    )}
                                </td>
                            </tr>
                        ))}
                        {shardsError && (
                            <div className="badge bg-danger rounded-pill margin-top-xxs">{shardsError}</div>
                        )}
                    </tbody>
                </Table>
            )}
            <h3 className="mb-1">
                {t("createDatabase.manualNodeSelection.nodesTitle", {
                    context: isSharded ? "orchestrator" : "available",
                })}
            </h3>
            <div className="mb-2">
                <small>{t("createDatabase.manualNodeSelection.minimum")}</small>
            </div>
            <div>
                <NodeSet>
                    <NodeSetLabel>
                        <Checkbox
                            size="lg"
                            toggleSelection={toggleAllNodeTags}
                            indeterminate={isSelectAllNodesIndeterminate}
                            selected={isSelectedAllNodes}
                            title={t("createDatabase.manualNodeSelection.selectAllTitle")}
                        />
                    </NodeSetLabel>
                    <NodeSetList>
                        {availableNodeTags.map((nodeTag) => (
                            <NodeSetItem key={nodeTag}>
                                <FormLabel title={t("createDatabase.manualNodeSelection.nodeTitle", { nodeTag })}>
                                    <Icon icon="node" color="node" />
                                    {nodeTag}
                                    <div className="d-flex justify-content-center">
                                        <Checkbox
                                            toggleSelection={() => toggleNodeTag(nodeTag)}
                                            selected={manualNodes.includes(nodeTag)}
                                        />
                                    </div>
                                </FormLabel>
                            </NodeSetItem>
                        ))}
                    </NodeSetList>
                </NodeSet>
            </div>
            {nodesError && <div className="badge bg-danger rounded-pill margin-top-xxs">{nodesError}</div>}
        </div>
    );
}

function getNodeOptions(availableNodeTags: string[], t: StudioTranslate<"databases">): SelectOptionWithIcon[] {
    return [
        {
            label: t("createDatabase.manualNodeSelection.none"),
            value: null,
        } satisfies SelectOptionWithIcon,
        ...availableNodeTags.map(
            (x) =>
                ({
                    label: x,
                    value: x,
                    icon: "node",
                    iconColor: "node",
                }) satisfies SelectOptionWithIcon
        ),
    ];
}
